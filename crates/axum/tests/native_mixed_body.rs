//! Mixed-source constructors, exact form schemas and body ownership over HTTP.
#![allow(clippy::unwrap_used)]

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::http::{HeaderMap, StatusCode};
use raddle::RuntimeBuilder;
use raddle_axum::native::{
    BodyMode, Endpoint, EndpointContext, EndpointContract, EndpointOutput, EndpointRegistration,
    EndpointResponse, HttpMethod, MultipartLimits, NativeApiBuilder, Parameter, ParameterSource,
    Problem, RequestInput,
};
use raddle_axum::{Api, ApiError, Permission, Principal};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::{Notify, oneshot};

const BUDGET: Duration = Duration::from_secs(8);

fn authenticate(headers: &HeaderMap) -> Result<Principal, ApiError> {
    if headers
        .get("authorization")
        .is_some_and(|value| value == "Bearer fixture")
    {
        Principal::try_new("verified-project", "operator", [Permission::Invoke])
    } else {
        Err(ApiError::unauthorized())
    }
}

#[derive(Serialize, JsonSchema)]
struct Receipt {
    id: u32,
    scale: u32,
    title: Option<String>,
    quantity: u32,
    note: Option<u32>,
    attachment: Option<Vec<u8>>,
    copies: Vec<Vec<u8>>,
    thumbnail: Option<String>,
    tenant: String,
}

struct AppService {
    base_quantity: u32,
}

struct MixedForm<const FILES: bool>(Arc<AppService>);

impl<const FILES: bool> Endpoint for MixedForm<FILES> {
    type Input = Receipt;
    type Resource = Receipt;
    type Error = Infallible;

    async fn before_bind(&self, input: &mut RequestInput) -> Result<(), Problem> {
        assert!(input.multipart().is_err());
        let _title = input.form().await?.value_optional::<String>("job-title")?;
        Ok(())
    }

    async fn bind(&self, input: &mut RequestInput) -> Result<Receipt, Problem> {
        let id = input.parameters.required_path("id")?;
        let scale = input.parameters.query("read-scale", 1u32)?;
        let form = input.form().await?;
        let attachment = if FILES {
            Some(
                form.files("document")
                    .next()
                    .ok_or_else(|| Problem::invalid("document"))?
                    .bytes
                    .to_vec(),
            )
        } else {
            None
        };
        Ok(Receipt {
            id,
            scale,
            title: form.value_optional("job-title")?,
            quantity: form.value("ship-qty", self.0.base_quantity)?,
            note: form.value_optional("priority")?,
            attachment,
            copies: form
                .files("document")
                .map(|file| file.bytes.to_vec())
                .collect(),
            thumbnail: form
                .files("thumb")
                .next()
                .and_then(|file| file.filename.clone()),
            tenant: String::new(),
        })
    }

    async fn handle(
        &self,
        context: &mut EndpointContext,
        mut input: Receipt,
    ) -> Result<EndpointOutput<Receipt>, Infallible> {
        input.tenant = context.principal().unwrap().tenant().to_owned();
        Ok(EndpointResponse::Json(input).into())
    }
}

#[derive(Deserialize, JsonSchema)]
struct JsonBody {
    #[serde(rename = "job-title")]
    title: String,
}

struct MixedJson(Arc<AppService>);

impl Endpoint for MixedJson {
    type Input = Receipt;
    type Resource = Receipt;
    type Error = Infallible;

    async fn bind(&self, input: &mut RequestInput) -> Result<Receipt, Problem> {
        assert!(input.form().await.is_err());
        let id = input.parameters.required_path("id")?;
        let scale = input.parameters.query("read-scale", 1u32)?;
        let body = input.json::<JsonBody>().await?;
        Ok(Receipt {
            id,
            scale,
            title: body.map(|body| body.title),
            quantity: self.0.base_quantity,
            note: None,
            attachment: None,
            copies: Vec::new(),
            thumbnail: None,
            tenant: String::new(),
        })
    }

    async fn handle(
        &self,
        context: &mut EndpointContext,
        mut input: Receipt,
    ) -> Result<EndpointOutput<Receipt>, Infallible> {
        input.tenant = context.principal().unwrap().tenant().to_owned();
        Ok(EndpointResponse::Json(input).into())
    }

    fn body_schema(&self) -> Value {
        serde_json::to_value(schemars::schema_for!(JsonBody)).unwrap()
    }
}

fn mixed_contract(name: &str, body: BodyMode) -> EndpointContract {
    let mut contract = EndpointContract::new(HttpMethod::Post, &format!("/{name}/{{id}}"), name);
    contract.parameters = vec![
        Parameter::typed::<u32>("id", ParameterSource::Path, true),
        Parameter::typed::<u32>("read-scale", ParameterSource::Query, false).default(1),
    ];
    contract.body = body;
    contract
}

async fn listener(
    api: Api,
) -> (
    std::net::SocketAddr,
    oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel();
    let server = tokio::spawn(async move {
        axum::serve(listener, api.router())
            .with_graceful_shutdown(async {
                let _ = stopped.await;
            })
            .await
            .unwrap();
    });
    (address, stop, server)
}

async fn problem(response: reqwest::Response, name: &str) {
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert!(response.json::<Value>().await.unwrap()["errors"][name].is_array());
}

fn schema<'a>(spec: &'a Value, reference: &Value) -> &'a Value {
    spec.pointer(
        reference["$ref"]
            .as_str()
            .unwrap()
            .strip_prefix('#')
            .unwrap(),
    )
    .unwrap()
}

#[tokio::test]
async fn mixed_form_constructor_and_named_files_share_the_declared_body_only() {
    let service = Arc::new(AppService { base_quantity: 9 });
    let mut runtime = RuntimeBuilder::default();
    let mut form = mixed_contract("form", BodyMode::Form(MultipartLimits::default()));
    form.accepts = Some("application/x-www-form-urlencoded".into());
    form.parameters.extend([
        Parameter::typed::<String>("job-title", ParameterSource::Form, true),
        Parameter::typed::<u32>("ship-qty", ParameterSource::Form, false).default(9),
        Parameter::typed::<Option<u32>>("priority", ParameterSource::Form, false),
    ]);
    let form =
        EndpointRegistration::prepare(&mut runtime, form, MixedForm::<false>(Arc::clone(&service)))
            .unwrap();
    let mut files = mixed_contract("files", BodyMode::Form(MultipartLimits::default()));
    files.accepts = Some("multipart/form-data".into());
    files.parameters.push(Parameter::typed::<String>(
        "job-title",
        ParameterSource::Form,
        true,
    ));
    let mut document = Parameter::typed::<Vec<String>>("document", ParameterSource::Form, true);
    document.schema["items"]["format"] = json!("binary");
    files.parameters.push(document);
    let mut thumb = Parameter::typed::<Option<String>>("thumb", ParameterSource::Form, false);
    thumb.schema["format"] = json!("binary");
    files.parameters.push(thumb);
    let files =
        EndpointRegistration::prepare(&mut runtime, files, MixedForm::<true>(Arc::clone(&service)))
            .unwrap();
    let optional = mixed_contract(
        "json",
        BodyMode::Json {
            optional: true,
            max_bytes: 2048,
        },
    );
    let mut conflicting = optional.clone();
    conflicting.parameters.push(Parameter::typed::<String>(
        "not-a-form",
        ParameterSource::Form,
        false,
    ));
    assert!(
        EndpointRegistration::prepare(&mut runtime, conflicting, MixedJson(Arc::clone(&service)))
            .is_err()
    );
    let optional =
        EndpointRegistration::prepare(&mut runtime, optional, MixedJson(service)).unwrap();
    let mut builder = NativeApiBuilder::new(runtime.build(), authenticate);
    builder
        .endpoint(form)
        .unwrap()
        .endpoint(files)
        .unwrap()
        .endpoint(optional)
        .unwrap();
    let api = builder.build();

    let spec = api.specification();
    let form = &spec["paths"]["/form/{id}"]["post"];
    let names: Vec<_> = form["parameters"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| &p["name"])
        .collect();
    assert_eq!(names, ["id", "read-scale"]);
    assert_eq!(form["requestBody"]["required"], true);
    let content = &form["requestBody"]["content"];
    assert!(content.get("multipart/form-data").is_none());
    let declared = &content["application/x-www-form-urlencoded"]["schema"];
    assert_eq!(declared["required"], json!(["job-title"]));
    assert_eq!(
        schema(spec, &declared["properties"]["ship-qty"])["default"],
        9
    );
    assert!(declared["properties"].get("id").is_none());
    assert!(declared["properties"].get("read-scale").is_none());
    let files = &spec["paths"]["/files/{id}"]["post"]["requestBody"]["content"];
    assert!(files.get("application/x-www-form-urlencoded").is_none());
    let declared_files = &files["multipart/form-data"]["schema"];
    assert_eq!(declared_files["required"], json!(["job-title", "document"]));
    assert_eq!(
        schema(spec, &declared_files["properties"]["document"])["items"]["format"],
        "binary"
    );
    let optional = &spec["paths"]["/json/{id}"]["post"]["requestBody"];
    assert_eq!(optional["required"], false);
    let body = schema(
        spec,
        &optional["content"]["application/json"]["schema"]["anyOf"][0],
    );
    assert_eq!(body["required"], json!(["job-title"]));
    assert!(body["properties"].get("id").is_none());
    assert!(body["properties"].get("read-scale").is_none());

    let (address, stop, server) = listener(api).await;
    let client = reqwest::Client::builder().timeout(BUDGET).build().unwrap();
    let post = |path: &str| {
        client
            .post(format!("http://{address}{path}"))
            .bearer_auth("fixture")
    };
    let encoded = |value: &'static str| {
        post("/form/17?read-scale=2&ship-qty=111")
            .header("content-type", "application/x-www-form-urlencoded")
            .body(value)
    };
    let response = encoded("Job-Title=First+Job&id=999&read-scale=555&tenant=spoofed")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(response["id"], 17);
    assert_eq!(response["scale"], 2);
    assert_eq!(response["title"], "First Job");
    assert_eq!(response["quantity"], 9);
    assert!(response["note"].is_null());
    assert_eq!(response["tenant"], "verified-project");
    let response = encoded("job-title=Second&SHIP-QTY=41&priority=3")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(response["quantity"], 41);
    assert_eq!(response["note"], 3);
    problem(encoded("ship-qty=41").send().await.unwrap(), "job-title").await;
    problem(
        encoded("job-title=bad&ship-qty=nope").send().await.unwrap(),
        "ship-qty",
    )
    .await;
    problem(
        encoded("job-title=repeated&Ship-Qty=1&SHIP-QTY=2")
            .send()
            .await
            .unwrap(),
        "ship-qty",
    )
    .await;

    use reqwest::multipart::{Form, Part};
    let form = Form::new()
        .text("job-title", "files")
        .part("other", Part::bytes(vec![84]).file_name("other.bin"))
        .part("Document", Part::bytes(vec![0, 255]).file_name("first.bin"))
        .part("document", Part::bytes(vec![1, 2]).file_name("second.bin"));
    let response = post("/files/27")
        .multipart(form)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(response["attachment"], json!([0, 255]));
    assert_eq!(response["copies"], json!([[0, 255], [1, 2]]));
    assert!(response["thumbnail"].is_null());
    let wrong_file = Form::new()
        .text("job-title", "files")
        .part("other", Part::bytes(vec![84]).file_name("other.bin"));
    problem(
        post("/files/27")
            .multipart(wrong_file)
            .send()
            .await
            .unwrap(),
        "document",
    )
    .await;
    problem(
        post("/files/27")
            .multipart(
                Form::new()
                    .text("job-title", "files")
                    .text("document", "not a file"),
            )
            .send()
            .await
            .unwrap(),
        "document",
    )
    .await;

    let mixed_json = post("/json/42?read-scale=3")
        .json(&json!({"job-title":"json","tenant":"hint"}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(mixed_json["id"], 42);
    assert_eq!(mixed_json["scale"], 3);
    assert_eq!(mixed_json["title"], "json");
    assert_eq!(mixed_json["tenant"], "verified-project");
    assert_eq!(
        post("/json/42")
            .body(r#"{"job-title":"present without media"}"#)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNSUPPORTED_MEDIA_TYPE
    );
    stop.send(()).unwrap();
    server.await.unwrap();
}

struct DropMarker(Arc<Notify>);

impl Drop for DropMarker {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}

struct Streamed {
    entered: Arc<Notify>,
    released: Arc<Notify>,
    completed: Arc<AtomicUsize>,
}

#[tokio::test]
async fn cookie_form_and_stream_csrf_gate_body_access_on_normal_routes() {
    use raddle_axum::native::{CookieSessions, CsrfPolicy};

    let sessions = CookieSessions::new(4, false).unwrap();
    let principal = Principal::try_new("tenant", "operator", [Permission::Invoke]).unwrap();
    let issued = sessions.issue(principal.clone(), BUDGET + BUDGET).unwrap();
    let other = sessions.issue(principal, BUDGET + BUDGET).unwrap();
    let cookie = issued.set_cookie.split(';').next().unwrap();

    let mut runtime = RuntimeBuilder::default();
    let mut form = mixed_contract("protected", BodyMode::Form(MultipartLimits::default()));
    form.csrf = CsrfPolicy::Session(sessions.clone());
    let service = Arc::new(AppService { base_quantity: 2 });
    let form =
        EndpointRegistration::prepare(&mut runtime, form, MixedForm::<false>(Arc::clone(&service)))
            .unwrap();
    let exempt = mixed_contract("exempt", BodyMode::Form(MultipartLimits::default()));
    let exempt =
        EndpointRegistration::prepare(&mut runtime, exempt, MixedForm::<true>(service)).unwrap();
    let mut stream = EndpointContract::new(HttpMethod::Post, "/stream", "stream");
    stream.body = BodyMode::Multipart(MultipartLimits::default());
    stream.csrf = CsrfPolicy::Session(sessions.clone());
    let entered = Arc::new(Notify::new());
    let completed = Arc::new(AtomicUsize::new(0));
    let stream = EndpointRegistration::prepare(
        &mut runtime,
        stream,
        Streamed {
            entered: Arc::clone(&entered),
            released: Arc::new(Notify::new()),
            completed: Arc::clone(&completed),
        },
    )
    .unwrap();
    let mut api = NativeApiBuilder::cookie_sessions(runtime.build(), sessions);
    api.endpoint(form)
        .unwrap()
        .endpoint(exempt)
        .unwrap()
        .endpoint(stream)
        .unwrap();
    let api = api.build();
    for (path, required) in [
        ("/protected/{id}", true),
        ("/exempt/{id}", false),
        ("/stream", true),
    ] {
        let parameters = api.specification()["paths"][path]["post"]["parameters"]
            .as_array()
            .unwrap();
        let token = parameters
            .iter()
            .find(|parameter| parameter["name"] == "X-CSRF-Token");
        assert_eq!(
            token.is_some_and(|parameter| parameter["required"] == true),
            required
        );
    }
    let (address, stop, server) = listener(api).await;
    let client = reqwest::Client::builder().timeout(BUDGET).build().unwrap();
    let post = |path: &str| {
        client
            .post(format!("http://{address}{path}"))
            .header("cookie", cookie)
    };

    let form = || {
        post("/protected/1")
            .header("content-type", "application/x-www-form-urlencoded")
            .body(format!(
                "job-title=normal&X-CSRF-Token={}",
                issued.csrf_token
            ))
    };
    assert_eq!(
        form().send().await.unwrap().status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        form()
            .header("x-csrf-token", &other.csrf_token)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        form()
            .header("x-csrf-token", &issued.csrf_token)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    let part = || reqwest::multipart::Part::bytes(vec![0, 1, 255]).file_name("upload.bin");
    let exempt = reqwest::multipart::Form::new().part("document", part());
    assert_eq!(
        post("/exempt/1")
            .multipart(exempt)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // Send only headers on a real socket: a 400 must arrive without waiting
    // for the bytes the Content-Length promises.
    let client = tokio::net::TcpStream::connect(address).await.unwrap();
    let mut reader = BufReader::new(client);
    let incomplete = format!(
        "POST /stream HTTP/1.1\r\nHost: {address}\r\nCookie: {cookie}\r\nContent-Type: multipart/form-data; boundary=b\r\nContent-Length: 4096\r\n\r\n",
    );
    reader
        .get_mut()
        .write_all(incomplete.as_bytes())
        .await
        .unwrap();
    let mut status = String::new();
    tokio::time::timeout(BUDGET, reader.read_line(&mut status))
        .await
        .unwrap()
        .unwrap();
    assert!(status.starts_with("HTTP/1.1 400 "), "{status}");
    assert_eq!(completed.load(Ordering::Relaxed), 0);
    drop(reader);
    let complete = reqwest::multipart::Form::new().part("upload", part());
    let bytes: usize = post("/stream")
        .header("x-csrf-token", &issued.csrf_token)
        .multipart(complete)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(bytes, 3);
    assert_eq!(completed.load(Ordering::Relaxed), 1);
    stop.send(()).unwrap();
    server.await.unwrap();
}

impl Endpoint for Streamed {
    type Input = usize;
    type Resource = usize;
    type Error = Infallible;

    async fn bind(&self, input: &mut RequestInput) -> Result<usize, Problem> {
        let _active = DropMarker(Arc::clone(&self.released));
        assert!(input.form().await.is_err());
        let reader = input.multipart()?;
        let mut field = reader
            .next_field()
            .await?
            .ok_or_else(|| Problem::invalid("upload"))?;
        let mut bytes = 0;
        while let Some(chunk) = field
            .chunk()
            .await
            .map_err(|_| Problem::invalid("upload"))?
        {
            bytes += chunk.len();
            self.entered.notify_one();
        }
        Ok(bytes)
    }

    async fn handle(
        &self,
        _: &mut EndpointContext,
        bytes: usize,
    ) -> Result<EndpointOutput<usize>, Infallible> {
        self.completed.fetch_add(1, Ordering::Relaxed);
        Ok(EndpointResponse::Json(bytes).into())
    }
}

#[tokio::test]
async fn client_disconnect_releases_a_partially_read_multipart_and_the_only_admission_permit() {
    let entered = Arc::new(Notify::new());
    let released = Arc::new(Notify::new());
    let completed = Arc::new(AtomicUsize::new(0));
    let mut runtime = RuntimeBuilder::try_new(1).unwrap();
    let mut stream = EndpointContract::new(HttpMethod::Post, "/stream", "stream");
    stream.body = BodyMode::Multipart(MultipartLimits::default());
    let stream = EndpointRegistration::prepare(
        &mut runtime,
        stream,
        Streamed {
            entered: Arc::clone(&entered),
            released: Arc::clone(&released),
            completed: Arc::clone(&completed),
        },
    )
    .unwrap();
    let mut builder = NativeApiBuilder::new(runtime.build(), authenticate);
    builder.endpoint(stream).unwrap();
    let (address, stop, server) = listener(builder.build()).await;

    let mut client = tokio::net::TcpStream::connect(address).await.unwrap();
    let start = format!(
        "POST /stream HTTP/1.1\r\nHost: {address}\r\nAuthorization: Bearer fixture\r\nContent-Type: multipart/form-data; boundary=b\r\nContent-Length: 8192\r\n\r\n--b\r\nContent-Disposition: form-data; name=\"upload\"; filename=\"partial.bin\"\r\n\r\n"
    );
    client.write_all(start.as_bytes()).await.unwrap();
    client.write_all(&[12; 2048]).await.unwrap();
    tokio::time::timeout(BUDGET, entered.notified())
        .await
        .unwrap();
    drop(client);
    tokio::time::timeout(BUDGET, released.notified())
        .await
        .unwrap();
    assert_eq!(completed.load(Ordering::Relaxed), 0);

    let client = reqwest::Client::builder().timeout(BUDGET).build().unwrap();
    let request = reqwest::multipart::Form::new().part(
        "upload",
        reqwest::multipart::Part::bytes(vec![0, 1, 255]).file_name("complete.bin"),
    );
    let bytes: usize = client
        .post(format!("http://{address}/stream"))
        .bearer_auth("fixture")
        .multipart(request)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(bytes, 3);
    assert_eq!(completed.load(Ordering::Relaxed), 1);
    stop.send(()).unwrap();
    server.await.unwrap();
}
