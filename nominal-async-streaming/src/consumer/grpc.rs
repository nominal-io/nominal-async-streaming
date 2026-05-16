use std::collections::BTreeMap;
use std::fmt::{self, Debug, Formatter};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use arc_swap::ArcSwap;
use async_channel;
use parking_lot::Condvar;
use nominal_api::tonic::nominal::direct_channel_writer::v2::ArrayPoints as V2ArrayPoints;
use nominal_api::tonic::nominal::direct_channel_writer::v2::DoubleArrayPoint as V2DoubleArrayPoint;
use nominal_api::tonic::nominal::direct_channel_writer::v2::DoubleArrayPoints as V2DoubleArrayPoints;
use nominal_api::tonic::nominal::direct_channel_writer::v2::DoublePoints as V2DoublePoints;
use nominal_api::tonic::nominal::direct_channel_writer::v2::IntPoints as V2IntPoints;
use nominal_api::tonic::nominal::direct_channel_writer::v2::Points as V2Points;
use nominal_api::tonic::nominal::direct_channel_writer::v2::RecordsBatch;
use nominal_api::tonic::nominal::direct_channel_writer::v2::StringArrayPoint as V2StringArrayPoint;
use nominal_api::tonic::nominal::direct_channel_writer::v2::StringArrayPoints as V2StringArrayPoints;
use nominal_api::tonic::nominal::direct_channel_writer::v2::StringPoints as V2StringPoints;
use nominal_api::tonic::nominal::direct_channel_writer::v2::StructPoints as V2StructPoints;
use nominal_api::tonic::nominal::direct_channel_writer::v2::Uint64Points as V2Uint64Points;
use nominal_api::tonic::nominal::direct_channel_writer::v2::array_points::ArrayType as V2ArrayType;
use nominal_api::tonic::nominal::direct_channel_writer::v2::points::Points as V2PointsVariant;
use nominal_api::tonic::nominal::storage::writer::StreamBatchesRequest;
use nominal_api::tonic::nominal::storage::writer::StreamBatchesResponse;
use nominal_api::tonic::nominal::types::time::Timestamp as NominalTimestamp;
use parking_lot::Mutex;
use tonic::codec::ProstCodec;
use tonic::codegen::http;
use tracing::{debug, warn};

use crate::consumer::{ConsumerError, ConsumerResult, WriteRequestConsumer};
use crate::types::ColumnarValues;
use crate::types::WriteRequest;

/// Trait implemented by the fallback consumer that receives unacked batches
/// when the gRPC stream fails and all reconnect attempts are exhausted.
///
/// Any `WriteRequestConsumer + Clone + Debug + 'static` automatically implements
/// this trait via the blanket impl below. The `()` impl is a zero-cost no-op.
pub trait GrpcFallback: Clone + Send + Sync + Debug + 'static {
    fn on_failure(&self, request: Arc<WriteRequest>);
}

impl GrpcFallback for () {
    fn on_failure(&self, _: Arc<WriteRequest>) {}
}

impl<C> GrpcFallback for C
where
    C: WriteRequestConsumer + Clone + Debug + 'static,
{
    fn on_failure(&self, request: Arc<WriteRequest>) {
        if let Err(e) = self.consume(request) {
            warn!("gRPC fallback consume failed: {e}");
        }
    }
}

const CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

pub struct GrpcStreamConsumer<F: GrpcFallback = ()> {
    endpoint: String,
    bearer_token: String,
    data_source_rid: String,
    unflushed_points: Arc<AtomicUsize>,
    handle: tokio::runtime::Handle,
    next_seq: AtomicU64,
    /// seq → (original request, point_count). Kept across reconnects for replay.
    pending: Arc<Mutex<BTreeMap<u64, (Arc<WriteRequest>, usize)>>>,
    /// Notified whenever `pending` transitions to empty or the stream dies.
    drain_condvar: Arc<Condvar>,
    /// Wrapped in Arc so a test handle can share a reference before the consumer is moved.
    stream_tx: Arc<ArcSwap<Option<async_channel::Sender<StreamBatchesRequest>>>>,
    /// Serialises concurrent reconnect attempts (double-checked lock with stream_tx).
    connect_mutex: Mutex<()>,
    max_reconnect_attempts: u32,
    fallback: F,
}

/// Lightweight handle to a `GrpcStreamConsumer` that can be used to simulate stream failures.
/// Obtained via [`GrpcStreamConsumer::test_handle`] before moving the consumer into a stream.
///
/// This is a testing aid. It is not part of the public API.
#[doc(hidden)]
pub struct GrpcStreamConsumerTestHandle {
    stream_tx: Arc<ArcSwap<Option<async_channel::Sender<StreamBatchesRequest>>>>,
    drain_condvar: Arc<Condvar>,
}

impl GrpcStreamConsumerTestHandle {
    /// Force-close the stream to simulate a failure.
    pub fn kill_stream_for_test(&self) {
        self.stream_tx.store(Arc::new(None));
        self.drain_condvar.notify_all();
    }
}

impl<F: GrpcFallback> GrpcStreamConsumer<F> {
    pub fn new(
        endpoint: impl Into<String>,
        bearer_token: impl Into<String>,
        data_source_rid: impl Into<String>,
        unflushed_points: Arc<AtomicUsize>,
        handle: tokio::runtime::Handle,
        fallback: F,
        max_reconnect_attempts: u32,
    ) -> Self {
        Self {
            endpoint: endpoint.into(),
            bearer_token: bearer_token.into(),
            data_source_rid: data_source_rid.into(),
            unflushed_points,
            handle,
            next_seq: AtomicU64::new(0),
            pending: Arc::new(Mutex::new(BTreeMap::new())),
            drain_condvar: Arc::new(Condvar::new()),
            stream_tx: Arc::new(ArcSwap::new(Arc::new(None))),
            connect_mutex: Mutex::new(()),
            max_reconnect_attempts,
            fallback,
        }
    }

    fn grpc_endpoint(base_url: &str) -> Result<String, ConsumerError> {
        let url = base_url.parse::<url::Url>().map_err(|e| {
            ConsumerError::RequestError(format!("invalid endpoint URL: {e}"))
        })?;
        let scheme = url.scheme();
        let host = url.host_str().ok_or_else(|| {
            ConsumerError::RequestError("endpoint URL has no host".to_string())
        })?;
        Ok(match url.port() {
            Some(port) => format!("{scheme}://{host}:{port}"),
            None => format!("{scheme}://{host}"),
        })
    }

    fn ensure_connected(&self) -> ConsumerResult<async_channel::Sender<StreamBatchesRequest>> {
        if let Some(tx) = self.stream_tx.load().as_ref() {
            if !tx.is_closed() {
                return Ok(tx.clone());
            }
        }
        let _guard = self.connect_mutex.lock();
        if let Some(tx) = self.stream_tx.load().as_ref() {
            if !tx.is_closed() {
                return Ok(tx.clone());
            }
        }
        let tx = self.handle.block_on(async {
            tokio::time::timeout(CONNECT_TIMEOUT, self.connect())
                .await
                .map_err(|_| ConsumerError::RequestError("gRPC connect timed out".into()))?
        })?;
        self.stream_tx.store(Arc::new(Some(tx.clone())));
        Ok(tx)
    }

    async fn connect(&self) -> ConsumerResult<async_channel::Sender<StreamBatchesRequest>> {
        let grpc_ep = Self::grpc_endpoint(&self.endpoint)?;
        let channel = tonic::transport::Endpoint::from_shared(grpc_ep)
            .map_err(|e| ConsumerError::RequestError(format!("bad endpoint: {e}")))?
            .connect_timeout(CONNECT_TIMEOUT)
            .connect()
            .await
            .map_err(|e| ConsumerError::RequestError(format!("gRPC connect failed: {e}")))?;

        let (tx, rx) = async_channel::bounded::<StreamBatchesRequest>(4);

        let mut request = tonic::Request::new(rx);
        request.metadata_mut().insert(
            "authorization",
            format!("Bearer {}", self.bearer_token)
                .parse()
                .map_err(|_| ConsumerError::RequestError("invalid bearer token".to_string()))?,
        );

        let mut grpc = tonic::client::Grpc::new(channel);
        tokio::time::timeout(CONNECT_TIMEOUT, grpc.ready())
            .await
            .map_err(|_| ConsumerError::RequestError("gRPC ready timed out".into()))?
            .map_err(|e| ConsumerError::RequestError(format!("gRPC service not ready: {e}")))?;

        let codec: ProstCodec<StreamBatchesRequest, StreamBatchesResponse> = ProstCodec::default();
        let path = http::uri::PathAndQuery::from_static(
            "/nominal.storage.writer.AsyncChannelWriterService/StreamBatches",
        );
        let response = tokio::time::timeout(
            CONNECT_TIMEOUT,
            grpc.streaming(request, path, codec),
        )
        .await
        .map_err(|_| ConsumerError::RequestError("StreamBatches RPC timed out".into()))?
        .map_err(|e| ConsumerError::RequestError(format!("StreamBatches call failed: {e}")))?;

        let ack_stream = response.into_inner();

        // Spawn ack receiver before sending any frames so no ack arrives unobserved.
        self.handle.spawn(run_ack_receiver(
            ack_stream,
            Arc::clone(&self.unflushed_points),
            Arc::clone(&self.pending),
            Arc::clone(&self.drain_condvar),
        ));

        // Replay any frames pending from the previous stream with fresh sequence numbers.
        // At-least-once: the server may have already committed some of these, which is fine.
        let replay: Vec<StreamBatchesRequest> = {
            let mut map = self.pending.lock();
            if map.is_empty() {
                vec![]
            } else {
                let old: Vec<(Arc<WriteRequest>, usize)> = std::mem::take(&mut *map).into_values().collect();
                let frames: Vec<StreamBatchesRequest> = old.iter().map(|(req, _)| {
                    let seq = self.next_seq.fetch_add(1, Ordering::Relaxed);
                    StreamBatchesRequest {
                        batches: series_to_batches(req),
                        data_source_rid: self.data_source_rid.clone(),
                        sequence: seq,
                    }
                }).collect();
                for (frame, (req, cnt)) in frames.iter().zip(old.iter()) {
                    map.insert(frame.sequence, (Arc::clone(req), *cnt));
                }
                frames
            }
        };

        if !replay.is_empty() {
            debug!("replaying {} pending frames on new gRPC stream", replay.len());
        }
        for frame in replay {
            tx.send(frame).await
                .map_err(|_| ConsumerError::RequestError("gRPC replay send failed".into()))?;
        }

        Ok(tx)
    }

    /// Returns a lightweight handle that can simulate stream failures in tests.
    /// Call this before moving the consumer into a `NominalDatasetStream`.
    #[doc(hidden)]
    pub fn test_handle(&self) -> GrpcStreamConsumerTestHandle {
        GrpcStreamConsumerTestHandle {
            stream_tx: Arc::clone(&self.stream_tx),
            drain_condvar: Arc::clone(&self.drain_condvar),
        }
    }
}

const ACK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

async fn run_ack_receiver(
    mut ack_stream: tonic::codec::Streaming<StreamBatchesResponse>,
    unflushed_points: Arc<AtomicUsize>,
    pending: Arc<Mutex<BTreeMap<u64, (Arc<WriteRequest>, usize)>>>,
    drain_condvar: Arc<Condvar>,
) {
    loop {
        match tokio::time::timeout(ACK_TIMEOUT, ack_stream.message()).await {
            Err(_elapsed) => {
                warn!("gRPC ack stream timed out after {}s", ACK_TIMEOUT.as_secs());
                break;
            }
            Ok(Ok(Some(ack))) => {
                let seq = ack.acked_sequence;
                let mut map = pending.lock();
                let released = map.remove(&seq).map(|(_, count)| count).unwrap_or(0);
                let remaining = map.len();
                if remaining == 0 {
                    drain_condvar.notify_all();
                }
                drop(map);
                debug!("gRPC ack seq={seq}, released={released} points, pending_frames={remaining}");
                if released > 0 {
                    unflushed_points.fetch_sub(released, Ordering::Release);
                }
            }
            Ok(Ok(None)) => {
                debug!("gRPC ack stream closed by server");
                break;
            }
            Ok(Err(status)) => {
                warn!("gRPC ack stream error: {status}");
                break;
            }
        }
    }

    // Leave pending intact for Drop to retry via reconnect.
    // Dropping ack_stream closes rx → tx.is_closed() becomes true → ensure_connected() reconnects.
    let remaining = pending.lock().len();
    if remaining > 0 {
        warn!("gRPC ack receiver exiting with {remaining} unacked frames; will retry on reconnect");
    } else {
        debug!("gRPC ack receiver exiting cleanly");
    }
    drain_condvar.notify_all();
}

impl<F: GrpcFallback> WriteRequestConsumer for GrpcStreamConsumer<F> {
    fn consume(&self, request: Arc<WriteRequest>) -> ConsumerResult<()> {
        let batches = series_to_batches(&request);
        let point_count = batches_point_count(&batches);
        let seq = self.next_seq.fetch_add(1, Ordering::Relaxed);

        let tx = match self.ensure_connected() {
            Ok(tx) => tx,
            Err(e) => {
                self.fallback.on_failure(Arc::clone(&request));
                self.unflushed_points.fetch_sub(point_count, Ordering::Release);
                return Err(e);
            }
        };

        self.pending.lock().insert(seq, (Arc::clone(&request), point_count));

        let frame = StreamBatchesRequest {
            batches,
            data_source_rid: self.data_source_rid.clone(),
            sequence: seq,
        };

        if let Err(e) = tx.send_blocking(frame) {
            self.pending.lock().remove(&seq);
            self.fallback.on_failure(Arc::clone(&request));
            self.unflushed_points.fetch_sub(point_count, Ordering::Release);
            return Err(ConsumerError::RequestError(format!("gRPC send error: {e}")));
        }

        Ok(())
    }

    fn manages_unflushed_points(&self) -> bool {
        true
    }
}

impl<F: GrpcFallback> Drop for GrpcStreamConsumer<F> {
    fn drop(&mut self) {
        fn stream_live(s: &Arc<ArcSwap<Option<async_channel::Sender<StreamBatchesRequest>>>>) -> bool {
            match &**s.load() {
                Some(tx) => !tx.is_closed(),
                None => false,
            }
        }

        let mut attempts = 0u32;
        loop {
            {
                let mut guard = self.pending.lock();
                while !guard.is_empty() && stream_live(&self.stream_tx) {
                    self.drain_condvar.wait(&mut guard);
                }
                if guard.is_empty() {
                    return;
                }
            }

            // Stream died with unacked frames.
            if attempts >= self.max_reconnect_attempts {
                let mut guard = self.pending.lock();
                for (_, (req, cnt)) in std::mem::take(&mut *guard) {
                    self.fallback.on_failure(req);
                    self.unflushed_points.fetch_sub(cnt, Ordering::Release);
                }
                return;
            }

            let delay = Duration::from_millis(100 * (1u64 << attempts)).min(Duration::from_secs(5));
            warn!(
                "gRPC stream failed ({}/{} retries); reconnecting in {delay:?}",
                attempts + 1,
                self.max_reconnect_attempts,
            );
            std::thread::sleep(delay);
            attempts += 1;
            let _ = self.ensure_connected();
        }
    }
}

impl<F: GrpcFallback> Debug for GrpcStreamConsumer<F> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("GrpcStreamConsumer")
            .field("endpoint", &self.endpoint)
            .field("data_source_rid", &self.data_source_rid)
            .field("fallback", &self.fallback)
            .finish()
    }
}

fn series_to_batches(request: &WriteRequest) -> Vec<RecordsBatch> {
    request.series.iter().map(|s| {
        let timestamps: Vec<NominalTimestamp> = s.points.timestamps_ns.iter().map(|&ns| NominalTimestamp {
            seconds: Some(ns / 1_000_000_000),
            nanos: Some(ns % 1_000_000_000),
        }).collect();

        let v2_points = match &s.points.values {
            ColumnarValues::Doubles(v) => Some(V2Points {
                timestamps,
                points: Some(V2PointsVariant::DoublePoints(V2DoublePoints {
                    points: v.clone(),
                })),
            }),
            ColumnarValues::Strings(v) => Some(V2Points {
                timestamps,
                points: Some(V2PointsVariant::StringPoints(V2StringPoints {
                    points: v.clone(),
                })),
            }),
            ColumnarValues::Integers(v) => Some(V2Points {
                timestamps,
                points: Some(V2PointsVariant::IntPoints(V2IntPoints {
                    points: v.clone(),
                })),
            }),
            ColumnarValues::Uint64s(v) => Some(V2Points {
                timestamps,
                points: Some(V2PointsVariant::Uint64Points(V2Uint64Points {
                    points: v.clone(),
                })),
            }),
            ColumnarValues::Structs(v) => Some(V2Points {
                timestamps,
                points: Some(V2PointsVariant::StructPoints(V2StructPoints {
                    points: v.clone(),
                })),
            }),
            ColumnarValues::DoubleArrays(v) => {
                let pts: Vec<V2DoubleArrayPoint> = v
                    .iter()
                    .map(|arr| V2DoubleArrayPoint { value: arr.clone() })
                    .collect();
                Some(V2Points {
                    timestamps,
                    points: Some(V2PointsVariant::ArrayPoints(V2ArrayPoints {
                        array_type: Some(V2ArrayType::DoubleArrayPoints(V2DoubleArrayPoints {
                            points: pts,
                        })),
                    })),
                })
            }
            ColumnarValues::StringArrays(v) => {
                let pts: Vec<V2StringArrayPoint> = v
                    .iter()
                    .map(|arr| V2StringArrayPoint { value: arr.clone() })
                    .collect();
                Some(V2Points {
                    timestamps,
                    points: Some(V2PointsVariant::ArrayPoints(V2ArrayPoints {
                        array_type: Some(V2ArrayType::StringArrayPoints(V2StringArrayPoints {
                            points: pts,
                        })),
                    })),
                })
            }
        };

        RecordsBatch {
            channel: s.channel.clone(),
            tags: s.tags.clone(),
            points: v2_points,
        }
    }).collect()
}

fn batches_point_count(batches: &[RecordsBatch]) -> usize {
    batches
        .iter()
        .map(|b| {
            b.points
                .as_ref()
                .map(|p| p.timestamps.len())
                .unwrap_or(0)
        })
        .sum()
}
