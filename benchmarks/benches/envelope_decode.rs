//! Decode an incoming wire envelope into a typed application message.

use std::hint::black_box;

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use raddle::wire::{Envelope, EnvelopeLimits, WireMessage};
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct OrderPlaced {
    order_number: u64,
    sku: String,
    quantity: u32,
}

impl WireMessage for OrderPlaced {
    const NAME: &'static str = "orders.placed";
    const VERSION: u32 = 1;
}

fn decode_envelope(criterion: &mut Criterion) {
    let order = OrderPlaced {
        order_number: 8351,
        sku: "notebook-blue".into(),
        quantity: 3,
    };
    let id = "5df09a66-9c57-44d6-9004-becc7e3c3a28".parse().unwrap();
    let created_at = "2026-01-01T12:00:00Z".parse().unwrap();
    let envelope = Envelope::with_identity(id, created_at, &order).unwrap();
    let bytes = envelope.to_vec().unwrap();
    let limits = EnvelopeLimits::default();
    let decode = |input: &[u8]| {
        Envelope::from_slice(input, limits)
            .unwrap()
            .decode::<OrderPlaced>()
            .unwrap()
    };
    assert_eq!(decode(&bytes), order);

    let mut group = criterion.benchmark_group("wire");
    group.throughput(Throughput::Bytes(bytes.len() as u64));
    group.bench_function("decode_typed_envelope", |bencher| {
        bencher.iter(|| black_box(decode(black_box(&bytes))));
    });
    group.finish();
}

criterion_group!(benches, decode_envelope);
criterion_main!(benches);
