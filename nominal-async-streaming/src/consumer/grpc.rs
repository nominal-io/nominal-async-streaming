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
use prost::Message as _;
use tonic::codec::Codec;
use tonic::codec::DecodeBuf;
use tonic::codec::Decoder;
use tonic::codec::EncodeBuf;
use tonic::codec::Encoder;
use tonic::codec::ProstCodec;
use tonic::codec::CompressionEncoding;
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

/// gRPC frame compression algorithm for `GrpcStreamConsumer`.
///
/// `Gzip` uses standard gRPC-level compression (supported by both tonic and grpc-java).
/// `Snappy` applies application-level snappy compression: the serialized proto bytes are
/// snappy-compressed before sending. The mock benchmark server understands this encoding
/// via the `x-nominal-encoding: snappy` request header; the real Nominal backend does not.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum GrpcCompression {
    #[default]
    None,
    Gzip,
    Snappy,
}

// --- Application-level snappy codec (mock server only) ----------------------

/// Encodes `StreamBatchesRequest` by prost-serializing then snappy-compressing the bytes.
/// The gRPC frame compression flag is left at 0 (not compressed at the gRPC level);
/// the `x-nominal-encoding: snappy` request header signals the encoding to the mock server.
struct SnappyEncoder;

impl Encoder for SnappyEncoder {
    type Item = StreamBatchesRequest;
    type Error = tonic::Status;

    fn encode(&mut self, item: Self::Item, dst: &mut EncodeBuf<'_>) -> Result<(), Self::Error> {
        let proto_bytes = item.encode_to_vec();
        let compressed = snap::raw::Encoder::new()
            .compress_vec(&proto_bytes)
            .map_err(|e| tonic::Status::internal(e.to_string()))?;
        use prost::bytes::BufMut as _;
        dst.put_slice(&compressed);
        Ok(())
    }
}

/// Decodes `StreamBatchesResponse` from plain prost bytes (responses are never snappy-compressed).
struct ProstResponseDecoder;

impl Decoder for ProstResponseDecoder {
    type Item = StreamBatchesResponse;
    type Error = tonic::Status;

    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Self::Error> {
        StreamBatchesResponse::decode(src)
            .map(Some)
            .map_err(|e| tonic::Status::internal(e.to_string()))
    }
}

/// Client-side codec: snappy-compressed requests, plain prost responses.
#[derive(Default)]
struct SnappyRequestCodec;

impl Codec for SnappyRequestCodec {
    type Encode = StreamBatchesRequest;
    type Decode = StreamBatchesResponse;
    type Encoder = SnappyEncoder;
    type Decoder = ProstResponseDecoder;

    fn encoder(&mut self) -> SnappyEncoder {
        SnappyEncoder
    }

    fn decoder(&mut self) -> ProstResponseDecoder {
        ProstResponseDecoder
    }
}

const CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

struct StreamSlot {
    tx: Arc<ArcSwap<Option<async_channel::Sender<StreamBatchesRequest>>>>,
    connect_mutex: Mutex<()>,
    pending: Arc<Mutex<BTreeMap<u64, (Arc<WriteRequest>, usize)>>>,
}

pub struct GrpcStreamConsumer<F: GrpcFallback = ()> {
    endpoint: String,
    bearer_token: String,
    data_source_rid: String,
    unflushed_points: Arc<AtomicUsize>,
    handle: tokio::runtime::Handle,
    next_seq: AtomicU64,
    next_slot: AtomicUsize,
    slots: Box<[StreamSlot]>,
    /// Notified whenever any slot's `pending` transitions to empty or a stream dies.
    drain_condvar: Arc<Condvar>,
    /// Held only in Drop while waiting on drain_condvar; never held during consume().
    drain_lock: Mutex<()>,
    max_reconnect_attempts: u32,
    /// Capacity of the per-slot async channel used to pipeline frames to the server.
    /// Higher values allow more frames in-flight simultaneously, enabling the server
    /// to process them in parallel on its write executor.
    max_inflight_frames: usize,
    compression: GrpcCompression,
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
        stream_count: usize,
        max_inflight_frames: usize,
        compression: GrpcCompression,
    ) -> Self {
        let drain_condvar = Arc::new(Condvar::new());
        let slots = (0..stream_count.max(1))
            .map(|_| StreamSlot {
                tx: Arc::new(ArcSwap::new(Arc::new(None))),
                connect_mutex: Mutex::new(()),
                pending: Arc::new(Mutex::new(BTreeMap::new())),
            })
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            endpoint: endpoint.into(),
            bearer_token: bearer_token.into(),
            data_source_rid: data_source_rid.into(),
            unflushed_points,
            handle,
            next_seq: AtomicU64::new(0),
            next_slot: AtomicUsize::new(0),
            slots,
            drain_condvar,
            drain_lock: Mutex::new(()),
            max_reconnect_attempts,
            max_inflight_frames: max_inflight_frames.max(1),
            compression,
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

    fn ensure_connected_slot(&self, slot: &StreamSlot) -> ConsumerResult<async_channel::Sender<StreamBatchesRequest>> {
        if let Some(tx) = slot.tx.load().as_ref() {
            if !tx.is_closed() {
                return Ok(tx.clone());
            }
        }
        let _guard = slot.connect_mutex.lock();
        if let Some(tx) = slot.tx.load().as_ref() {
            if !tx.is_closed() {
                return Ok(tx.clone());
            }
        }
        let tx = self.handle.block_on(async {
            tokio::time::timeout(CONNECT_TIMEOUT, self.connect_slot(slot))
                .await
                .map_err(|_| ConsumerError::RequestError("gRPC connect timed out".into()))?
        })?;
        slot.tx.store(Arc::new(Some(tx.clone())));
        Ok(tx)
    }

    async fn connect_slot(&self, slot: &StreamSlot) -> ConsumerResult<async_channel::Sender<StreamBatchesRequest>> {
        let grpc_ep = Self::grpc_endpoint(&self.endpoint)?;
        let is_https = grpc_ep.starts_with("https://");
        let mut endpoint = tonic::transport::Endpoint::from_shared(grpc_ep)
            .map_err(|e| ConsumerError::RequestError(format!("bad endpoint: {e}")))?
            .connect_timeout(CONNECT_TIMEOUT);
        if is_https {
            let tls = tonic::transport::ClientTlsConfig::new().with_webpki_roots();
            endpoint = endpoint
                .tls_config(tls)
                .map_err(|e| ConsumerError::RequestError(format!("TLS config error: {e}")))?;
        }
        let channel = endpoint
            .connect()
            .await
            .map_err(|e| ConsumerError::RequestError(format!("gRPC connect failed: {e}")))?;

        // Collect frames pending from the previous stream for replay.
        // At-least-once: the server may have already committed some of these, which is fine.
        let replay: Vec<StreamBatchesRequest> = {
            let mut map = slot.pending.lock();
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

        // Size the channel to hold replay frames plus in-flight headroom.
        // Replay frames are pre-loaded so they arrive at the server before any new frames.
        let channel_cap = replay.len() + self.max_inflight_frames;
        let (tx, rx) = async_channel::bounded::<StreamBatchesRequest>(channel_cap);

        if !replay.is_empty() {
            debug!("replaying {} pending frames on new gRPC stream", replay.len());
            for frame in replay {
                // channel_cap >= replay.len(), so try_send always succeeds here.
                let _ = tx.try_send(frame);
            }
        }

        let mut request = tonic::Request::new(rx);
        request.metadata_mut().insert(
            "authorization",
            format!("Bearer {}", self.bearer_token)
                .parse()
                .map_err(|_| ConsumerError::RequestError("invalid bearer token".to_string()))?,
        );
        if self.compression == GrpcCompression::Snappy {
            request.metadata_mut().insert(
                "x-nominal-encoding",
                "snappy".parse().expect("static header value"),
            );
        }

        let mut grpc = tonic::client::Grpc::new(channel);
        if self.compression == GrpcCompression::Gzip {
            grpc = grpc
                .send_compressed(CompressionEncoding::Gzip)
                .accept_compressed(CompressionEncoding::Gzip);
        }
        tokio::time::timeout(CONNECT_TIMEOUT, grpc.ready())
            .await
            .map_err(|_| ConsumerError::RequestError("gRPC ready timed out".into()))?
            .map_err(|e| ConsumerError::RequestError(format!("gRPC service not ready: {e}")))?;

        let path = http::uri::PathAndQuery::from_static(
            "/nominal.storage.writer.AsyncChannelWriterService/StreamBatches",
        );

        // Spawn the streaming RPC and ack receiver in the background.
        //
        // grpc.streaming() blocks until the server sends response headers.
        // Channel-writer (gRPC-Java) only sends response headers after receiving the first
        // request message. By returning `tx` to consume() before streaming() completes,
        // the first real frame sent by consume() flows through the channel, the server
        // receives it and replies with headers, and streaming() unblocks — no deadlock.
        let unflushed_points = Arc::clone(&self.unflushed_points);
        let pending = Arc::clone(&slot.pending);
        let drain_condvar = Arc::clone(&self.drain_condvar);
        let compression = self.compression;
        self.handle.spawn(async move {
            let mut grpc = grpc;
            let response_result = match compression {
                GrpcCompression::Snappy => {
                    grpc.streaming(request, path, SnappyRequestCodec).await
                }
                _ => {
                    grpc.streaming(request, path, ProstCodec::<StreamBatchesRequest, StreamBatchesResponse>::default()).await
                }
            };
            let response = match response_result {
                Ok(r) => r,
                Err(e) => {
                    warn!("gRPC StreamBatches RPC failed: {e}");
                    // `rx` is dropped (inside the failed request), so `tx.is_closed()`
                    // becomes true. ensure_connected_slot() will reconnect on the next consume().
                    drain_condvar.notify_all();
                    return;
                }
            };
            run_ack_receiver(response.into_inner(), unflushed_points, pending, drain_condvar).await;
        });

        Ok(tx)
    }

    /// Returns a lightweight handle that can simulate stream failures in tests.
    /// Call this before moving the consumer into a `NominalDatasetStream`.
    #[doc(hidden)]
    pub fn test_handle(&self) -> GrpcStreamConsumerTestHandle {
        GrpcStreamConsumerTestHandle {
            stream_tx: Arc::clone(&self.slots[0].tx),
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
    // Dropping ack_stream closes rx → tx.is_closed() becomes true → ensure_connected_slot() reconnects.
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
        let slot_idx = self.next_slot.fetch_add(1, Ordering::Relaxed) % self.slots.len();
        let slot = &self.slots[slot_idx];

        let tx = match self.ensure_connected_slot(slot) {
            Ok(tx) => tx,
            Err(e) => {
                self.fallback.on_failure(Arc::clone(&request));
                return Err(e);
            }
        };

        slot.pending.lock().insert(seq, (Arc::clone(&request), point_count));

        let frame = StreamBatchesRequest {
            batches,
            data_source_rid: self.data_source_rid.clone(),
            sequence: seq,
        };

        if let Err(e) = tx.send_blocking(frame) {
            slot.pending.lock().remove(&seq);
            self.fallback.on_failure(Arc::clone(&request));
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
        fn slot_live(slot: &StreamSlot) -> bool {
            match &**slot.tx.load() {
                Some(tx) => !tx.is_closed(),
                None => false,
            }
        }
        fn slot_has_pending(slot: &StreamSlot) -> bool {
            !slot.pending.lock().is_empty()
        }

        let mut attempts = 0u32;
        loop {
            {
                let mut guard = self.drain_lock.lock();
                while self.slots.iter().any(|s| slot_has_pending(s) && slot_live(s)) {
                    self.drain_condvar.wait(&mut guard);
                }
                if !self.slots.iter().any(slot_has_pending) {
                    return;
                }
            }

            // At least one slot died with unacked frames.
            if attempts >= self.max_reconnect_attempts {
                for slot in self.slots.iter() {
                    let mut guard = slot.pending.lock();
                    for (_, (req, _cnt)) in std::mem::take(&mut *guard) {
                        self.fallback.on_failure(req);
                    }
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
            for slot in self.slots.iter() {
                if slot_has_pending(slot) && !slot_live(slot) {
                    let _ = self.ensure_connected_slot(slot);
                }
            }
        }
    }
}

impl<F: GrpcFallback> Debug for GrpcStreamConsumer<F> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("GrpcStreamConsumer")
            .field("endpoint", &self.endpoint)
            .field("data_source_rid", &self.data_source_rid)
            .field("slots", &self.slots.len())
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
