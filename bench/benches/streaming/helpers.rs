use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;
use std::time::UNIX_EPOCH;

use nominal_async_streaming::consumer::ConsumerResult;
use nominal_async_streaming::consumer::WriteRequestConsumer;
use nominal_async_streaming::consumer::grpc::GrpcCompression;
use nominal_async_streaming::consumer::grpc::GrpcStreamConsumer;
use nominal_async_streaming::prelude::*;
use nominal_async_streaming::stream::NominalDatasetStream;
use nominal_async_streaming::stream::NominalStreamOpts;
use nominal_async_streaming::types::WriteRequest;

pub fn make_double_points(n: usize, enqueue_ns: u64) -> Vec<DoublePoint> {
    let now_ns = UNIX_EPOCH.elapsed().unwrap().as_nanos() as i64;
    (0..n)
        .map(|i| {
            let ts_ns = if i == 0 {
                enqueue_ns as i64
            } else {
                now_ns + i as i64
            };
            DoublePoint {
                timestamp: Some(Timestamp {
                    seconds: ts_ns / 1_000_000_000,
                    nanos: (ts_ns % 1_000_000_000) as i32,
                }),
                value: i as f64,
            }
        })
        .collect()
}

pub fn make_columnar_doubles(n: usize, enqueue_ns: u64) -> (Vec<i64>, Vec<f64>) {
    let now_ns = UNIX_EPOCH.elapsed().unwrap().as_nanos() as i64;
    let timestamps_ns: Vec<i64> = (0..n)
        .map(|i| if i == 0 { enqueue_ns as i64 } else { now_ns + i as i64 })
        .collect();
    let values: Vec<f64> = (0..n).map(|i| i as f64).collect();
    (timestamps_ns, values)
}

/// A fallback consumer that logs the point count and discards the data.
/// Used in benchmarks to measure the overhead of the fallback path without
/// consuming disk space.
#[derive(Debug, Clone)]
pub struct LoggingFallback;

impl WriteRequestConsumer for LoggingFallback {
    fn consume(&self, request: Arc<WriteRequest>) -> ConsumerResult<()> {
        let total: usize = request.series.iter().map(|s| s.points.timestamps_ns.len()).sum();
        tracing::warn!("grpc fallback: dropped {total} points");
        Ok(())
    }
}

fn make_stream_with_compression(
    rt: &tokio::runtime::Handle,
    token: &str,
    dataset_rid: &str,
    endpoint: &str,
    drain_timeout: Duration,
    compression: GrpcCompression,
) -> NominalDatasetStream {
    let opts = NominalStreamOpts { drain_timeout, ..NominalStreamOpts::default() };
    let unflushed_points = Arc::new(AtomicUsize::new(0));
    let consumer = GrpcStreamConsumer::new(
        endpoint,
        token,
        dataset_rid,
        Arc::clone(&unflushed_points),
        rt.clone(),
        (),
        opts.max_reconnect_attempts,
        opts.grpc_stream_count,
        opts.grpc_max_inflight_frames,
        compression,
    );
    NominalDatasetStream::new_with_consumer_shared(consumer, opts, unflushed_points)
}

pub fn make_stream(
    rt: &tokio::runtime::Handle,
    token: &str,
    dataset_rid: &str,
    endpoint: &str,
    drain_timeout: Duration,
) -> NominalDatasetStream {
    make_stream_with_compression(rt, token, dataset_rid, endpoint, drain_timeout, GrpcCompression::None)
}

pub fn make_stream_with_fallback(
    rt: &tokio::runtime::Handle,
    token: &str,
    dataset_rid: &str,
    endpoint: &str,
    drain_timeout: Duration,
) -> NominalDatasetStream {
    let opts = NominalStreamOpts { drain_timeout, ..NominalStreamOpts::default() };
    let unflushed_points = Arc::new(AtomicUsize::new(0));
    let consumer = GrpcStreamConsumer::new(
        endpoint,
        token,
        dataset_rid,
        Arc::clone(&unflushed_points),
        rt.clone(),
        LoggingFallback,
        opts.max_reconnect_attempts,
        opts.grpc_stream_count,
        opts.grpc_max_inflight_frames,
        GrpcCompression::None,
    );
    NominalDatasetStream::new_with_consumer_shared(consumer, opts, unflushed_points)
}

pub fn make_stream_gzip(
    rt: &tokio::runtime::Handle,
    token: &str,
    dataset_rid: &str,
    endpoint: &str,
    drain_timeout: Duration,
) -> NominalDatasetStream {
    make_stream_with_compression(rt, token, dataset_rid, endpoint, drain_timeout, GrpcCompression::Gzip)
}

/// Application-level snappy compression. Only works with the mock gRPC server;
/// the real Nominal backend does not support this encoding.
pub fn make_stream_snappy(
    rt: &tokio::runtime::Handle,
    token: &str,
    dataset_rid: &str,
    endpoint: &str,
    drain_timeout: Duration,
) -> NominalDatasetStream {
    make_stream_with_compression(rt, token, dataset_rid, endpoint, drain_timeout, GrpcCompression::Snappy)
}

pub fn run_session(
    stream: &NominalDatasetStream,
    cd: &ChannelDescriptor,
    n_enqueues: usize,
    pts_per: usize,
    delay_ms: u64,
) {
    for i in 0..n_enqueues {
        let enqueue_ns = UNIX_EPOCH.elapsed().unwrap().as_nanos() as u64;
        stream.enqueue(cd, make_columnar_doubles(pts_per, enqueue_ns));
        if delay_ms > 0 && i % 5 != 0 && i + 1 < n_enqueues {
            std::thread::sleep(Duration::from_millis(delay_ms));
        }
    }
}
