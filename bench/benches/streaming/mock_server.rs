use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::task::{Context, Poll};
use std::time::UNIX_EPOCH;

use futures::channel::mpsc;
use nominal_api::tonic::nominal::storage::writer::StreamBatchesRequest;
use nominal_api::tonic::nominal::storage::writer::StreamBatchesResponse;
use prost::Message as _;
use tonic::Request;
use tonic::Response;
use tonic::Status;
use tonic::Streaming;
use tonic::codec::Codec;
use tonic::codec::CompressionEncoding;
use tonic::codec::DecodeBuf;
use tonic::codec::Decoder;
use tonic::codec::EncodeBuf;
use tonic::codec::Encoder;
use tonic::codec::ProstCodec;
use tonic::codegen::http;

/// Spawns a tonic gRPC mock server on a random port. Returns the port.
pub fn spawn_mock_grpc_server(
    latency_samples: Arc<Mutex<Vec<u64>>>,
    rt: &tokio::runtime::Handle,
) -> u16 {
    let addr: std::net::SocketAddr = "127.0.0.1:0".parse().unwrap();
    let listener = rt.block_on(tokio::net::TcpListener::bind(addr)).unwrap();
    let port = listener.local_addr().unwrap().port();

    let samples = Arc::clone(&latency_samples);
    rt.spawn(async move {
        let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
        tonic::transport::Server::builder()
            .add_service(StreamingWriterService { latency_samples: samples })
            .serve_with_incoming(incoming)
            .await
            .unwrap();
    });

    port
}

// --- service implementation -------------------------------------------------

#[derive(Clone)]
struct StreamingWriterService {
    latency_samples: Arc<Mutex<Vec<u64>>>,
}

type BoxStream<T> =
    Pin<Box<dyn futures::Stream<Item = Result<T, Status>> + Send + 'static>>;

impl tonic::server::NamedService for StreamingWriterService {
    const NAME: &'static str =
        "nominal.storage.writer.AsyncChannelWriterService";
}

impl<B> tonic::codegen::Service<http::Request<B>> for StreamingWriterService
where
    B: tonic::codegen::Body + Send + 'static,
    B::Data: Send,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>> + Send,
{
    type Response = http::Response<tonic::body::Body>;
    type Error = std::convert::Infallible;
    type Future = Pin<
        Box<dyn std::future::Future<Output = Result<Self::Response, Self::Error>> + Send>,
    >;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: http::Request<B>) -> Self::Future {
        let path = req.uri().path().to_string();
        let this = self.clone();
        Box::pin(async move {
            if path == "/nominal.storage.writer.AsyncChannelWriterService/StreamBatches" {
                let handler = StreamBatchesHandler { latency_samples: this.latency_samples };
                let use_snappy = req
                    .headers()
                    .get("x-nominal-encoding")
                    .map(|v| v.as_bytes() == b"snappy")
                    .unwrap_or(false);
                if use_snappy {
                    let mut grpc = tonic::server::Grpc::new(SnappyServerCodec::default());
                    Ok(grpc.streaming(handler, req).await)
                } else {
                    let mut grpc = tonic::server::Grpc::new(
                        ProstCodec::<StreamBatchesResponse, StreamBatchesRequest>::default(),
                    )
                    .accept_compressed(CompressionEncoding::Gzip);
                    Ok(grpc.streaming(handler, req).await)
                }
            } else {
                let res = http::Response::builder()
                    .status(http::StatusCode::NOT_FOUND)
                    .body(tonic::body::Body::empty())
                    .unwrap();
                Ok(res)
            }
        })
    }
}

struct StreamBatchesHandler {
    latency_samples: Arc<Mutex<Vec<u64>>>,
}

impl tonic::server::StreamingService<StreamBatchesRequest> for StreamBatchesHandler {
    type Response = StreamBatchesResponse;
    type ResponseStream = BoxStream<StreamBatchesResponse>;
    type Future = Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<Response<Self::ResponseStream>, Status>,
                > + Send
                + 'static,
        >,
    >;

    fn call(&mut self, request: Request<Streaming<StreamBatchesRequest>>) -> Self::Future {
        let samples = Arc::clone(&self.latency_samples);
        Box::pin(async move {
            let mut rx = request.into_inner();
            let (tx, rx_resp) = mpsc::unbounded::<Result<StreamBatchesResponse, Status>>();

            tokio::spawn(async move {
                while let Ok(Some(frame)) = rx.message().await {
                    let arrival_ns = UNIX_EPOCH.elapsed().unwrap().as_nanos() as u64;
                    if let Some(enqueue_ns) = decode_enqueue_ns_from_frame(&frame) {
                        if arrival_ns >= enqueue_ns {
                            samples.lock().unwrap().push(arrival_ns - enqueue_ns);
                        }
                    }
                    if tx
                        .unbounded_send(Ok(StreamBatchesResponse {
                            acked_sequence: frame.sequence,
                        }))
                        .is_err()
                    {
                        break;
                    }
                }
            });

            Ok(Response::new(Box::pin(rx_resp) as BoxStream<StreamBatchesResponse>))
        })
    }
}

fn decode_enqueue_ns_from_frame(frame: &StreamBatchesRequest) -> Option<u64> {
    let batch = frame.batches.first()?;
    let points = batch.points.as_ref()?;
    let ts = points.timestamps.first()?;
    let seconds = ts.seconds? as u64;
    let nanos = ts.nanos? as u64;
    Some(seconds * 1_000_000_000 + nanos)
}

// --- Snappy server codec ----------------------------------------------------

/// Decodes `StreamBatchesRequest` by snappy-decompressing then prost-decoding.
struct SnappyServerDecoder;

impl Decoder for SnappyServerDecoder {
    type Item = StreamBatchesRequest;
    type Error = Status;

    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Self::Error> {
        use prost::bytes::Buf as _;
        let data = src.copy_to_bytes(src.remaining());
        let decompressed = snap::raw::Decoder::new()
            .decompress_vec(&data)
            .map_err(|e| Status::internal(e.to_string()))?;
        StreamBatchesRequest::decode(decompressed.as_slice())
            .map(Some)
            .map_err(|e| Status::internal(e.to_string()))
    }
}

/// Encodes `StreamBatchesResponse` with standard prost (responses are never compressed).
struct ProstResponseEncoder<T>(PhantomData<T>);

impl<T: prost::Message> Encoder for ProstResponseEncoder<T> {
    type Item = T;
    type Error = Status;

    fn encode(&mut self, item: Self::Item, dst: &mut EncodeBuf<'_>) -> Result<(), Self::Error> {
        use prost::bytes::BufMut as _;
        let bytes = item.encode_to_vec();
        dst.put_slice(&bytes);
        Ok(())
    }
}

/// Server-side codec: plain prost responses, snappy-compressed request decoding.
#[derive(Default)]
struct SnappyServerCodec;

impl Codec for SnappyServerCodec {
    type Encode = StreamBatchesResponse;
    type Decode = StreamBatchesRequest;
    type Encoder = ProstResponseEncoder<StreamBatchesResponse>;
    type Decoder = SnappyServerDecoder;

    fn encoder(&mut self) -> Self::Encoder {
        ProstResponseEncoder(PhantomData)
    }

    fn decoder(&mut self) -> SnappyServerDecoder {
        SnappyServerDecoder
    }
}

// --- legacy helpers for the unit tests in main.rs --------------------------

#[allow(dead_code)]
pub fn decode_enqueue_ns(compressed_body: &[u8]) -> Option<u64> {
    use std::io::Read as _;
    let mut buf = Vec::new();
    snap::read::FrameDecoder::new(compressed_body)
        .read_to_end(&mut buf)
        .ok()?;
    decode_enqueue_ns_raw(&buf)
}

#[allow(dead_code)]
fn read_varint(buf: &[u8], pos: &mut usize) -> Option<u64> {
    let mut result = 0u64;
    let mut shift = 0u32;
    loop {
        let byte = *buf.get(*pos)?;
        *pos += 1;
        result |= ((byte & 0x7F) as u64) << shift;
        if byte & 0x80 == 0 {
            return Some(result);
        }
        shift += 7;
        if shift >= 64 {
            return None;
        }
    }
}

#[allow(dead_code)]
fn skip_proto_field(buf: &[u8], pos: &mut usize, wire_type: u8) -> Option<()> {
    match wire_type {
        0 => {
            read_varint(buf, pos)?;
        }
        1 => {
            *pos = pos.checked_add(8)?;
        }
        2 => {
            let n = read_varint(buf, pos)? as usize;
            *pos = pos.checked_add(n)?;
        }
        5 => {
            *pos = pos.checked_add(4)?;
        }
        _ => return None,
    }
    Some(())
}

#[allow(dead_code)]
fn proto_descend(buf: &[u8], target_field: u32) -> Option<&[u8]> {
    let mut pos = 0usize;
    while pos < buf.len() {
        let tag = read_varint(buf, &mut pos)? as u32;
        let field_num = tag >> 3;
        let wire_type = (tag & 0x7) as u8;
        if field_num == target_field {
            if wire_type != 2 {
                return None;
            }
            let len = read_varint(buf, &mut pos)? as usize;
            let end = pos.saturating_add(len).min(buf.len());
            return Some(&buf[pos..end]);
        }
        skip_proto_field(buf, &mut pos, wire_type)?;
    }
    None
}

#[allow(dead_code)]
fn decode_enqueue_ns_raw(buf: &[u8]) -> Option<u64> {
    let batch = proto_descend(buf, 1)?;
    let points_msg = proto_descend(batch, 3)?;
    let ts = proto_descend(points_msg, 1)?;
    let mut pos = 0;
    let mut seconds = 0i64;
    let mut nanos = 0i64;
    while pos < ts.len() {
        let tag = read_varint(ts, &mut pos)? as u32;
        match (tag >> 3, (tag & 7) as u8) {
            (1, 0) => seconds = read_varint(ts, &mut pos)? as i64,
            (2, 0) => nanos = read_varint(ts, &mut pos)? as i64,
            (_, wt) => skip_proto_field(ts, &mut pos, wt)?,
        }
    }
    Some(seconds as u64 * 1_000_000_000 + nanos as u64)
}
