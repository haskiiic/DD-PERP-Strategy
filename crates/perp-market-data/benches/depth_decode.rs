use criterion::{criterion_group, criterion_main, BatchSize, Criterion};
use perp_market_data::{decode_depth_update_simd, FastDepthUpdate};
use std::hint::black_box;

fn depth_payload(levels: usize) -> String {
    let mut payload = String::with_capacity(levels * 96 + 256);
    payload
        .push_str(r#"{"e":"depthUpdate","E":1734567890123,"s":"BTCUSDT","U":1001,"u":1004,"b":["#);
    for index in 0..levels {
        if index > 0 {
            payload.push(',');
        }
        payload.push_str(&format!(
            "[\"701{:02}.45000000\",\"1.25000000\"]",
            index % 90
        ));
    }
    payload.push_str(r#"],"a":["#);
    for index in 0..levels {
        if index > 0 {
            payload.push(',');
        }
        payload.push_str(&format!(
            "[\"701{:02}.55000000\",\"2.50000000\"]",
            index % 90
        ));
    }
    payload.push_str("]}");
    payload
}

fn bench_depth_decode(c: &mut Criterion) {
    let payload = depth_payload(32);
    let mut group = c.benchmark_group("orderbook_depth_decode_32x2");

    group.bench_function("serde_json_into_fixed_arrays", |b| {
        b.iter(|| {
            let update: FastDepthUpdate<32> =
                serde_json::from_slice(black_box(payload.as_bytes())).unwrap();
            black_box(update);
        })
    });

    group.bench_function("simd_json_into_fixed_arrays", |b| {
        b.iter_batched(
            || payload.as_bytes().to_vec(),
            |mut bytes| {
                let update = decode_depth_update_simd::<32>(black_box(&mut bytes)).unwrap();
                black_box(update);
            },
            BatchSize::SmallInput,
        )
    });

    group.finish();
}

criterion_group!(benches, bench_depth_decode);
criterion_main!(benches);
