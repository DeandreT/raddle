use super::*;
use raddle_axum::native::EndpointEffect;

#[derive(Serialize, JsonSchema)]
struct Filters {
    page: u32,
    ids: Vec<u32>,
    limit: u32,
    regions: Option<Vec<u32>>,
    tags: Vec<String>,
}

struct Search<const N: u8>(Arc<AtomicUsize>);

impl<const N: u8> Endpoint for Search<N> {
    type Input = Filters;
    type Resource = Filters;
    type Error = Infallible;

    async fn bind(&self, request: &mut RequestInput) -> Result<Filters, Problem> {
        let p = &request.parameters;
        Ok(Filters {
            page: p.query("page", 1)?,
            ids: p.query_many("id")?,
            limit: p.header("x-limit", 10)?,
            regions: p.header_optional_many("x-region", Some(vec![7]))?,
            tags: p.header_many("x-tag")?,
        })
    }

    async fn handle(
        &self,
        _: &mut EndpointContext,
        filters: Filters,
    ) -> Result<EndpointOutput<Filters>, Infallible> {
        let effects = self.0.clone();
        let effect: EndpointEffect = Box::new(move |_| {
            Box::pin(async move {
                effects.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
        });
        Ok((EndpointResponse::Json(filters), vec![effect]).into())
    }
}

fn search(name: &str) -> EndpointContract {
    use ParameterSource::{Header, Query};
    let mut c = EndpointContract::new(HttpMethod::Get, &format!("/{name}"), name);
    c.parameters = vec![
        Parameter::typed::<u32>("page", Query, false).default(1),
        Parameter::typed::<Vec<u32>>("id", Query, false),
        Parameter::typed::<u32>("x-limit", Header, false).default(10),
        Parameter::typed::<Vec<u32>>("x-region", Header, false).default(json!([7])),
        Parameter::typed::<Vec<String>>("x-tag", Header, false),
    ];
    c
}

#[tokio::test]
async fn strict_sources_reject_atomically_and_recover_on_independent_siblings() {
    let effects = Arc::new(AtomicUsize::new(0));
    let mut runtime = RuntimeBuilder::default();
    let mut query = search("query");
    query.query_policy = BindingPolicy::Strict;
    let mut headers = search("headers");
    headers.header_policy = BindingPolicy::Strict;
    let q =
        EndpointRegistration::prepare(&mut runtime, query, Search::<0>(effects.clone())).unwrap();
    let h =
        EndpointRegistration::prepare(&mut runtime, headers, Search::<1>(effects.clone())).unwrap();
    let default = EndpointRegistration::prepare(
        &mut runtime,
        search("defaults"),
        Search::<2>(effects.clone()),
    )
    .unwrap();
    let mut builder = NativeApiBuilder::new(runtime.build(), authenticate);
    builder
        .endpoint(q)
        .unwrap()
        .endpoint(h)
        .unwrap()
        .endpoint(default)
        .unwrap();
    let api = builder.build();
    let spec = api.specification();
    let op = &spec["paths"]["/headers"]["get"];
    let (required, schema) = parameter(spec, op, "x-region");
    assert!(!required);
    assert_eq!(schema["type"], "array");
    assert_eq!(schema["items"]["type"], "integer");
    assert_eq!(schema["default"], json!([7]));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let router = api.router();
    let (stop, stopped) = oneshot::channel();
    let server = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async {
                let _ = stopped.await;
            })
            .await
            .unwrap();
    });
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(8))
        .build()
        .unwrap();
    let get = |path: &str| client.get(format!("{url}/{path}")).bearer_auth("fixture");
    let defaults = json!({"page":1,"ids":[],"limit":10,"regions":[7],"tags":[]});
    for request in [
        get("headers"),
        get("headers")
            .header("x-limit", "")
            .header("x-region", ", ,")
            .header("x-tag", ""),
        get("query?page=&id=&id"),
        get("defaults?page=private&id=private")
            .header("x-limit", "private")
            .header("x-region", "private"),
    ] {
        let response = request.send().await.unwrap().error_for_status().unwrap();
        assert_eq!(response.json::<Value>().await.unwrap(), defaults);
    }
    assert_eq!(effects.load(Ordering::SeqCst), 4);

    for (request, alias) in [
        (get("query?page=private"), "page"),
        (get("query?page=%20"), "page"),
        (get("query?page=1&page=2"), "page"),
        (get("query?id=1&id=private&id=3"), "id"),
        (get("query?id=1,2"), "id"),
        (get("headers").header("x-limit", "private"), "x-limit"),
        (
            get("headers").header("x-limit", "1").header("x-limit", "2"),
            "x-limit",
        ),
        (get("headers").header("x-region", "private,2"), "x-region"),
        (
            get("headers").header("x-region", "1, private,3"),
            "x-region",
        ),
        (
            get("headers")
                .header("x-region", "1,2")
                .header("x-region", "private"),
            "x-region",
        ),
    ] {
        let response = request.send().await.unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "application/problem+json"
        );
        let problem = response.json::<Value>().await.unwrap();
        assert_eq!(problem["status"], 400);
        assert_eq!(problem["errors"][alias], json!(["Invalid value"]));
        assert!(!problem.to_string().contains("private"));
        assert_eq!(effects.load(Ordering::SeqCst), 4);
    }

    // Each sibling accepts malformed values only from its lenient source.
    let q = get("query?page=2&id=4&id=&id=5")
        .header("x-limit", "private")
        .header("x-region", "1,private,3")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(
        q,
        json!({"page":2,"ids":[4,5],"limit":10,"regions":[1,3],"tags":[]})
    );
    assert_eq!(effects.load(Ordering::SeqCst), 5);
    let h = get("headers?page=private&id=4&id=private&id=5")
        .header("X-Limit", "9")
        .header("X-Region", "1, , 2")
        .header("x-region", "3")
        .header("x-tag", "red, green")
        .header("x-tag", ",blue,")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(
        h,
        json!({"page":1,"ids":[4,5],"limit":9,"regions":[1,2,3],"tags":["red","green","blue"]})
    );
    assert_eq!(effects.load(Ordering::SeqCst), 6);
    stop.send(()).unwrap();
    server.await.unwrap();
}
