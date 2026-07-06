use std::hint::black_box;
use std::time::Instant;

use criterion::{criterion_group, criterion_main, Criterion, Throughput};

use mapx::kv::{RedbStore, Store};
use mapx::Map;

const KEYS: usize = 100_000;

fn bench_map(c: &mut Criterion) {
    let dir = tempfile::tempdir().unwrap();
    let store = RedbStore::new(dir.path().join("bench.db"), false).unwrap();
    let m: Map<String, u64> = Map::with_store(store).unwrap();

    let mut g = c.benchmark_group("map");
    g.throughput(Throughput::Elements(1));

    let mut i = 0u64;
    g.bench_function("set", |b| {
        b.iter(|| {
            i += 1;
            m.set(format!("key{}", i as usize % KEYS), i);
        })
    });

    for j in 0..KEYS {
        m.set(format!("key{j}"), j as u64);
    }
    g.bench_function("get", |b| {
        b.iter(|| {
            i += 1;
            black_box(m.get(&format!("key{}", i as usize % KEYS)))
        })
    });

    g.bench_function("has", |b| {
        b.iter(|| {
            i += 1;
            black_box(m.has(&format!("key{}", i as usize % KEYS)))
        })
    });

    g.throughput(Throughput::Elements(8));
    g.bench_function("set_8_threads", |b| {
        b.iter_custom(|iters| {
            let start = Instant::now();
            std::thread::scope(|s| {
                for t in 0..8u64 {
                    let m = &m;
                    s.spawn(move || {
                        for i in 0..iters {
                            m.set(format!("key{}", (t * iters + i) as usize % KEYS), i);
                        }
                    });
                }
            });
            start.elapsed()
        })
    });
    g.finish();
}

fn bench_kv(c: &mut Criterion) {
    let mut g = c.benchmark_group("kv");
    g.sample_size(20);

    let dir = tempfile::tempdir().unwrap();
    let nofsync = RedbStore::new(dir.path().join("nofsync.db"), false).unwrap();
    let mut i = 0u64;
    g.throughput(Throughput::Elements(1));
    g.bench_function("set_nofsync", |b| {
        b.iter(|| {
            i += 1;
            nofsync
                .set(format!("key{i}").as_bytes(), format!("value{i}").as_bytes())
                .unwrap();
        })
    });

    let fsync = RedbStore::new(dir.path().join("fsync.db"), true).unwrap();
    g.bench_function("set_fsync", |b| {
        b.iter(|| {
            i += 1;
            fsync
                .set(format!("key{i}").as_bytes(), format!("value{i}").as_bytes())
                .unwrap();
        })
    });

    let batch: Vec<_> = (0..1000)
        .map(|j| {
            (
                format!("key{j}").into_bytes(),
                format!("value{j}").into_bytes(),
            )
        })
        .collect();
    g.throughput(Throughput::Elements(1000));
    g.bench_function("apply_batch_1000_fsync", |b| {
        b.iter(|| fsync.apply(&batch, &[]).unwrap())
    });
    g.finish();
}

criterion_group!(benches, bench_map, bench_kv);
criterion_main!(benches);
