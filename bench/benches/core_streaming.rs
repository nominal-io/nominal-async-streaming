extern crate nominal_streaming;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use nominal_async_streaming::prelude::*;
use nominal_streaming_bench::SimulatedRequestConsumer;
use std::time::{Duration, UNIX_EPOCH};
use tracing_subscriber::EnvFilter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

fn simulated_stream() -> NominalDatasetStream {
    NominalDatasetStream::new_with_consumer(
        SimulatedRequestConsumer {
            duration_per_point: Duration::from_micros(1),
            min_time: Duration::from_millis(0),
            added_latency: Duration::from_millis(5),
        },
        Default::default(),
    )
}

fn batch_simulated(c: &mut Criterion) {
    let total_points = 1_000_000;
    let batch_sizes = vec![1, 10, 100, 1_000, 10_000, 100_000];

    let mut batch_group = c.benchmark_group("batch");

    for size in batch_sizes {
        batch_group.throughput(Throughput::Elements(total_points));

        batch_group.bench_with_input(BenchmarkId::new("simulated_core", size), &size, |b, &s| {
            b.iter(|| {
                let stream = simulated_stream();
                for batch in 0..total_points / s {
                    let mut points = Vec::new();
                    for i in 0..s {
                        let start_time = UNIX_EPOCH.elapsed().unwrap();
                        points.push(DoublePoint {
                            timestamp: Some(Timestamp {
                                seconds: start_time.as_secs() as i64,
                                nanos: start_time.subsec_nanos() as i32 + i as i32,
                            }),
                            value: (i % 50) as f64,
                        });
                    }

                    stream.enqueue(
                        &ChannelDescriptor::with_tags(
                            "channel_1",
                            [("batch_id", format!("{batch}"))],
                        ),
                        points,
                    );
                }
                drop(stream);
            });
        });
    }
    batch_group.finish();
}

fn writer_simulated(c: &mut Criterion) {
    let total_points = 1_000_000;

    let mut writer_group = c.benchmark_group("writer");

    writer_group.throughput(Throughput::Elements(total_points));

    writer_group.bench_function("simulated_core", |b| {
        b.iter(|| {
            let stream = simulated_stream();
            let cd = ChannelDescriptor::new("channel1");
            let mut writer = stream.double_writer(&cd);
            let start_time = UNIX_EPOCH.elapsed().unwrap();
            for i in 0..total_points {
                writer.push(start_time + Duration::from_nanos(i), (i % 50) as f64);
            }
        })
    });
}

criterion_group!(
    name = core;
    config = {
            tracing_subscriber::registry()
            .with(tracing_subscriber::fmt::layer())
            .with(EnvFilter::from_default_env()).init();
        Criterion::default()
    };
    targets = batch_simulated, writer_simulated
);

criterion_main!(core);
