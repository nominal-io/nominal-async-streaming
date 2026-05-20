/// Each benchmark creates one `NominalDatasetStream` per criterion sample (not per iteration)
/// and keeps it alive for all `iters` iterations in that sample. This pre-warms the gRPC
/// connection so TCP/TLS setup cost is not charged to the timing loop.
///
/// Within each iteration: the benchmark fires `n_enqueues` calls with bus-stop inter-arrival
/// delays, then calls `stream.flush()` — which blocks until all in-flight requests are
/// acknowledged — before starting the next iteration.
///
/// Two timing signals are captured:
///
/// - `Mean(ms)` (Criterion): producer active time — enqueue overhead only,
///   inter-arrival sleeps subtracted. Approximates throughput under continuous load.
/// - Throughput: derived from session time — wall clock from first enqueue until
///   `flush()` returns (all in-flight requests acknowledged). Includes inter-arrival
///   sleeps and final drain; represents end-to-end delivery rate.
///
/// Bus-stop model: every 5th arrival is back-to-back (burst); the rest wait
/// `inter_arrival_ms`. The total session length exceeds `max_request_delay`
/// (100ms default) so the batch processor fires from time to time mid-session.
///
/// Latency measurement: each enqueue records its wall-clock timestamp as the
/// first point's timestamp field. The mock server decompresses and decodes the
/// protobuf body, reads the timestamp, and records `arrival_ns - enqueue_ns`
/// in a shared vec. p50/p95/p99 are printed after each benchmark function
/// completes.
#[cfg(feature = "bench")]
mod helpers;
#[cfg(feature = "bench")]
mod mock_server;

// --- benchmark --------------------------------------------------------------
#[cfg(feature = "bench")]
use criterion::Criterion;
#[cfg(feature = "bench")]
use helpers::*;
#[cfg(feature = "bench")]
use mock_server::*;

#[cfg(feature = "bench")]
fn bench_streaming(c: &mut Criterion) {
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::time::Duration;
    use std::time::Instant;
    use std::time::UNIX_EPOCH;

    use criterion::Throughput;
    use nominal_async_streaming::prelude::*;

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .worker_threads(4)
        .thread_name("bench-tokio")
        .build()
        .unwrap();

    let latency_samples: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::new()));

    let (base_url, token, dataset_rid) = match std::env::var("NOMINAL_BENCH_URL") {
        Ok(url) => {
            let api_token = std::env::var("NOMINAL_API_TOKEN")
                .expect("NOMINAL_API_TOKEN must be set when --url is provided");
            let rid = std::env::var("NOMINAL_DATASET_RID")
                .expect("NOMINAL_DATASET_RID must be set when --url is provided");
            eprintln!("targeting backend at {url} (dataset: {rid})");
            (url, api_token, rid)
        }
        Err(_) => {
            let port = spawn_mock_grpc_server(Arc::clone(&latency_samples), rt.handle());
            eprintln!("targeting mock gRPC server at 127.0.0.1:{port}");
            (
                format!("http://127.0.0.1:{port}"),
                "bench-token".to_string(),
                "ri.catalog.main.dataset.bench".to_string(),
            )
        }
    };

    let is_mock = base_url.starts_with("http://127.0.0.1");

    let cd = ChannelDescriptor::new("bench");

    // (n_enqueues, pts_per_enqueue, inter_arrival_delay_ms)
    let workloads: &[(usize, usize, u64)] = &[
        (50, 10_000_000, 19),
        (50, 1_000_000, 19),
        (50, 10_000, 19),
        (50, 100, 19),
        (50, 1, 19),
    ];

    use nominal_async_streaming::stream::NominalDatasetStream;
    type MakeFn = fn(&tokio::runtime::Handle, &str, &str, &str, Duration) -> NominalDatasetStream;

    // grpc_snappy only runs against the mock server (real grpc-java doesn't support it).
    // grpc, grpc_fallback, and grpc_gzip run against both mock and real servers.
    let variants: Vec<(&str, MakeFn)> = {
        let mut v: Vec<(&str, MakeFn)> = vec![
            ("grpc", make_stream),
            ("grpc_fallback", make_stream_with_fallback),
            ("grpc_gzip", make_stream_gzip),
        ];
        if is_mock {
            v.push(("grpc_snappy", make_stream_snappy));
        }
        v
    };

    for (group_name, make_fn) in &variants {
        let group_name = *group_name;
        let make_fn = *make_fn;

        let mut group = c.benchmark_group(group_name);
        group.sample_size(15);
        group.measurement_time(Duration::from_secs(5));
        group.warm_up_time(Duration::from_secs(3));

        for &(n_enqueues, pts_per, delay_ms) in workloads {
            let total_pts = n_enqueues * pts_per;
            let label = format!("{}x{}pts_{}ms", n_enqueues, pts_per, delay_ms);

            // Scale drain timeout with workload size: 1s per 1K total elements, min 60s, max 600s.
            let drain_timeout = Duration::from_secs(
                ((total_pts / 1_000) as u64).clamp(60, 600),
            );
            let make = || make_fn(rt.handle(), &token, &dataset_rid, &base_url, drain_timeout);

            latency_samples.lock().unwrap().clear();

            let work_ns_accum: Arc<Mutex<Vec<(u64, u64, u64)>>> = Arc::new(Mutex::new(Vec::new()));

            group.throughput(Throughput::Elements(total_pts as u64));
            group.bench_function(&label, |b| {
                // Create one stream per criterion sample (outside the iter loop) so that
                // TCP/TLS connection setup is not charged to the timing loop.
                let stream = make();
                b.iter_custom(|iters| {
                    let bp_arc = Arc::clone(&stream.batch_processor_ns);
                    let disp_arc = Arc::clone(&stream.dispatcher_ns);
                    let had_errors = Arc::clone(&stream.had_errors);
                    let mut total = Duration::ZERO;
                    for _ in 0..iters {
                        let bp_before = bp_arc.load(std::sync::atomic::Ordering::Relaxed);
                        let disp_before = disp_arc.load(std::sync::atomic::Ordering::Relaxed);
                        let mut work = Duration::ZERO;
                        let t_session = Instant::now();
                        let mut t = t_session;
                        for i in 0..n_enqueues {
                            let enqueue_ns = UNIX_EPOCH.elapsed().unwrap().as_nanos() as u64;
                            stream.enqueue(&cd, make_columnar_doubles(pts_per, enqueue_ns));
                            if delay_ms > 0 && i % 5 != 0 && i + 1 < n_enqueues {
                                work += t.elapsed();
                                std::thread::sleep(Duration::from_millis(delay_ms));
                                t = Instant::now();
                            }
                        }
                        work += t.elapsed();
                        let t_flush = Instant::now();
                        stream.flush(); // blocks until all in-flight requests are acknowledged
                        work += t_flush.elapsed();
                        assert!(
                            !had_errors.load(std::sync::atomic::Ordering::Acquire),
                            "consumer error in bench iteration for {group_name}/{label}"
                        );
                        total += work;
                        let session_ns = t_session.elapsed().as_nanos() as u64;
                        let bp_delta = bp_arc
                            .load(std::sync::atomic::Ordering::Relaxed)
                            .saturating_sub(bp_before);
                        let disp_delta = disp_arc
                            .load(std::sync::atomic::Ordering::Relaxed)
                            .saturating_sub(disp_before);
                        work_ns_accum.lock().unwrap().push((bp_delta, disp_delta, session_ns));
                    }
                    total
                });
                drop(stream);
            });

            let (bp_ms, disp_ms, session_ms) = {
                let triples = work_ns_accum.lock().unwrap();
                let (bp_total, disp_total, session_total): (u64, u64, u64) =
                    triples.iter().fold((0, 0, 0), |(ba, da, sa), &(b, d, s)| {
                        (ba + b, da + d, sa + s)
                    });
                let n = triples.len().max(1) as u64;
                (
                    bp_total as f64 / n as f64 / 1e6,
                    disp_total as f64 / n as f64 / 1e6,
                    session_total as f64 / n as f64 / 1e6,
                )
            };

            let (p50_ms, p95_ms, p99_ms) = {
                let raw = latency_samples.lock().unwrap();
                let mut sorted = raw.clone();
                sorted.sort_unstable();
                let n = sorted.len();
                let pct = |p: usize| {
                    sorted
                        .get(((n * p + 99) / 100).saturating_sub(1))
                        .copied()
                        .unwrap_or(0) as f64
                        / 1e6
                };
                (pct(50), pct(95), pct(99))
            };

            println!(
                "BENCH_STATS:{{\"label\":\"{group_name}/{label}\",\"total_elements\":{total_pts},\
                 \"bp_ms\":{bp_ms:.1},\"disp_ms\":{disp_ms:.1},\"session_ms\":{session_ms:.1},\
                 \"p50_ms\":{p50_ms:.1},\"p95_ms\":{p95_ms:.1},\"p99_ms\":{p99_ms:.1}}}"
            );
        }

        group.finish();
    }
}

#[cfg(feature = "bench")]
criterion::criterion_group!(benches, bench_streaming);
#[cfg(feature = "bench")]
criterion::criterion_main!(benches);

#[cfg(not(feature = "bench"))]
fn main() {}
