use async_nats::RequestErrorKind;
use async_nats::jetstream::stream::{External, Source as StreamSource};
use raddle::wire::Envelope;
use raddle_nats::{JetStream, Provision, PublishOptions, StreamConfig};

use super::{DOMAIN, LEASE_BUDGET, Order, WAIT, consumer, core, options, source};

const SUBJECT: &str = "mirror.orders";
const PRIMARY: &str = "SHARED";
const MIRROR: &str = "MIRRORED";

#[tokio::test]
#[ignore = "requires the disposable NATS cross-account mirror configuration"]
async fn only_the_importing_account_mirrors_the_original() {
    let owner = core(options("north"), SUBJECT, 8).await;
    let allowed = core(options("south"), SUBJECT, 8).await;
    let denied = core(options("neighbor"), SUBJECT, 8).await;
    let sender = JetStream::new(owner.clone(), Some(DOMAIN)).unwrap();
    sender
        .provision_stream(
            StreamConfig {
                name: PRIMARY.into(),
                subjects: vec![SUBJECT.into()],
                ..Default::default()
            },
            Provision::Create,
        )
        .await
        .unwrap();
    let original = Envelope::encode(&Order(17))
        .unwrap()
        .with_header("tenant-id".into(), "north".into())
        .unwrap();
    let accepted = sender
        .send("orders", &original, PublishOptions::default())
        .await
        .unwrap();
    assert_eq!(accepted.stream, PRIMARY);
    assert_eq!(accepted.sequence, 1);

    let authorized = JetStream::new(allowed.clone(), Some(DOMAIN)).unwrap();
    let denied_mirror = JetStream::new(denied.clone(), Some(DOMAIN)).unwrap();
    let mirror = StreamConfig {
        name: MIRROR.into(),
        mirror: Some(StreamSource {
            name: PRIMARY.into(),
            filter_subject: Some(SUBJECT.into()),
            external: Some(External {
                api_prefix: "JS.NORTH".into(),
                delivery_prefix: Some("shared.mirror".into()),
            }),
            ..Default::default()
        }),
        ..Default::default()
    };
    for client in [&authorized, &denied_mirror] {
        client
            .provision_stream(mirror.clone(), Provision::Create)
            .await
            .unwrap();
        client
            .provision_stream(mirror.clone(), Provision::Verify)
            .await
            .unwrap();
    }
    let mut reader = authorized
        .receiver(
            MIRROR,
            consumer("observe", ""),
            Provision::Create,
            source("south"),
            LEASE_BUDGET,
        )
        .await
        .unwrap();
    let mut original_at_mirror = reader.receive(1, WAIT).await.unwrap().pop().unwrap();
    assert_eq!(
        original_at_mirror.body().unwrap(),
        original.to_vec().unwrap()
    );
    assert_eq!(original_at_mirror.decode().unwrap().id(), original.id());
    assert_eq!(original_at_mirror.position().stream, MIRROR);
    assert_eq!(original_at_mirror.position().sequence, accepted.sequence);
    assert_eq!(original_at_mirror.source().tenant, "south");
    original_at_mirror.complete().await.unwrap();

    // The same mirror intent exists in the neighboring account. Check the
    // missing broker import as well as empty reads so startup timing isn't
    // mistaken for an account denial.
    let peer = options("neighbor")
        .connect(std::env::var("RADDLE_NATS_URL").unwrap())
        .await
        .unwrap();
    let unimported = peer
        .request(
            "JS.NORTH.CONSUMER.CREATE.SHARED.check.mirror.orders",
            Default::default(),
        )
        .await
        .unwrap_err();
    assert_eq!(unimported.kind(), RequestErrorKind::NoResponders);
    let mut neighbor = denied_mirror
        .receiver(
            MIRROR,
            consumer("observe", ""),
            Provision::Create,
            source("neighbor"),
            LEASE_BUDGET,
        )
        .await
        .unwrap();
    assert!(neighbor.receive(1, WAIT).await.unwrap().is_empty());
    assert!(reader.receive(1, WAIT).await.unwrap().is_empty());
    println!(
        "import_mirrored_original_sequence=1 exact_original=true permitted_settlement=true neighbor_import_absent=true neighbor_mirror_empty=true"
    );

    drop((
        reader,
        neighbor,
        original_at_mirror,
        sender,
        authorized,
        denied_mirror,
    ));
    peer.drain().await.unwrap();
    denied.close().await.unwrap();
    allowed.close().await.unwrap();
    owner.close().await.unwrap();
}
