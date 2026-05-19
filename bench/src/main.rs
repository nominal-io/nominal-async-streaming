use nominal_async_streaming::consumer::{DualWriteRequestConsumer, RequestConsumerWithFallback};
use nominal_async_streaming::prelude::*;
use nominal_async_streaming::stream::NominalStreamOpts;
use nominal_streaming_bench::*;
use std::env::args;
use std::time::{Duration, Instant, UNIX_EPOCH};
use tracing::info;
use tracing::level_filters::LevelFilter;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

static FAKE_REQUEST_TIME: Duration = Duration::from_millis(250);

fn main() {
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::fmt::layer()
                .with_thread_ids(true)
                .with_thread_names(true)
                .with_line_number(true),
        )
        .with(
            EnvFilter::builder()
                .with_default_directive(LevelFilter::DEBUG.into())
                .from_env_lossy(),
        )
        .init();
    info!("logging initialized");

    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .worker_threads(12)
        .thread_name("tokio")
        .build()
        .expect("Failed to create Tokio runtime")
        .block_on(async_main());
}

async fn async_main() {
    let handle = tokio::runtime::Handle::current();
    let stream = match args().nth(1).as_deref() {
        None | Some("fallback") => NominalDatasetStream::new_with_consumer(
            RequestConsumerWithFallback::new(core_consumer(handle), file_consumer()),
            NominalStreamOpts::default(),
        ),
        Some("file") => {
            NominalDatasetStream::new_with_consumer(file_consumer(), NominalStreamOpts::default())
        }
        Some("core") => NominalDatasetStream::new_with_consumer(
            core_consumer(handle),
            NominalStreamOpts::default(),
        ),
        Some("dual") => NominalDatasetStream::new_with_consumer(
            DualWriteRequestConsumer::new(core_consumer(handle), file_consumer()),
            NominalStreamOpts::default(),
        ),
        Some("fake") => {
            let fake_time = args()
                .nth(2)
                .and_then(|s| s.parse::<u64>().ok())
                .map(Duration::from_millis)
                .unwrap_or(FAKE_REQUEST_TIME);
            NominalDatasetStream::new_with_consumer(
                fake_consumer(fake_time),
                NominalStreamOpts::default(),
            )
        }
        Some("simulated") => {
            let duration_per_point = args()
                .nth(2)
                .and_then(|s| s.parse::<u64>().ok())
                .map(Duration::from_micros)
                .unwrap_or(Duration::from_micros(1));
            let min_time = args()
                .nth(3)
                .and_then(|s| s.parse::<u64>().ok())
                .map(Duration::from_millis)
                .unwrap_or(Duration::from_millis(0));
            let added_latency = args()
                .nth(4)
                .and_then(|s| s.parse::<u64>().ok())
                .map(Duration::from_millis)
                .unwrap_or(Duration::from_millis(5));
            NominalDatasetStream::new_with_consumer(
                SimulatedRequestConsumer {
                    duration_per_point,
                    min_time,
                    added_latency,
                },
                NominalStreamOpts::default(),
            )
        }
        _ => panic!("Invalid argument"),
    };

    info!("created NominalDatasourceStream");

    let start = Instant::now();
    for batch in 0..500 {
        let mut points = Vec::new();
        for i in 0..100_000 {
            let start_time = UNIX_EPOCH.elapsed().unwrap();
            points.push(DoublePoint {
                timestamp: Some(Timestamp {
                    seconds: start_time.as_secs() as i64,
                    nanos: start_time.subsec_nanos() as i32 + i,
                }),
                value: (i % 50) as f64,
            });
        }

        stream.enqueue(
            &ChannelDescriptor::with_tags(
                "channel_1",
                [("batch_id".to_string(), format!("{batch}"))],
            ),
            points,
        );
    }

    info!("finished enqueueing points, waiting for flush");

    drop(stream); // wait for points to flush

    info!(
        "finished streaming points in {} ms",
        start.elapsed().as_millis()
    );
}
