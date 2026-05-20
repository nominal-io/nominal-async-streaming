use std::cmp::max;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::thread;
use std::time::Duration;

use conjure_object::BearerToken;
use conjure_object::ResourceIdentifier;
use nominal_async_streaming::consumer::{
    AvroFileConsumer, ConsumerResult, ListeningWriteRequestConsumer, WriteRequestConsumer,
};
use nominal_async_streaming::consumer::grpc::GrpcCompression;
use nominal_async_streaming::consumer::grpc::GrpcStreamConsumer;
use nominal_async_streaming::listener::LoggingListener;
use nominal_async_streaming::stream::NominalDatasetStream;
use nominal_async_streaming::stream::NominalStreamOpts;
use nominal_async_streaming::types::{ColumnarValues, WriteRequest};
use tokio::runtime::Handle;

pub static DATA_SOURCE_RID: &str =
    "ri.catalog.gov-staging.dataset.d61e3cf9-094b-4612-9c1d-619b48c335f9";

const STAGING_API_URL: &str = "https://api-staging.gov.nominal.io/api";

#[derive(Debug)]
pub struct FakeRequestConsumer(Duration);

impl WriteRequestConsumer for FakeRequestConsumer {
    fn consume(&self, _request: Arc<WriteRequest>) -> ConsumerResult<()> {
        thread::sleep(self.0);
        Ok(())
    }
}

pub fn fake_consumer(wait: Duration) -> ListeningWriteRequestConsumer<FakeRequestConsumer> {
    ListeningWriteRequestConsumer::new(FakeRequestConsumer(wait), vec![Arc::new(LoggingListener)])
}

#[derive(Debug)]
pub struct SimulatedRequestConsumer {
    pub duration_per_point: Duration,
    pub min_time: Duration,
    pub added_latency: Duration,
}

impl WriteRequestConsumer for SimulatedRequestConsumer {
    fn consume(&self, request: Arc<WriteRequest>) -> ConsumerResult<()> {
        let total_points: usize = request
            .series
            .iter()
            .map(|s| match &s.points.values {
                ColumnarValues::Doubles(v) => v.len(),
                ColumnarValues::Strings(v) => v.len(),
                ColumnarValues::Integers(v) => v.len(),
                ColumnarValues::Uint64s(v) => v.len(),
                ColumnarValues::Structs(v) => v.len(),
                ColumnarValues::DoubleArrays(v) => v.len(),
                ColumnarValues::StringArrays(v) => v.len(),
            })
            .sum();

        let sleep_duration = max(
            self.duration_per_point * (total_points as u32) + self.added_latency,
            self.min_time,
        );
        thread::sleep(sleep_duration);

        Ok(())
    }
}

pub fn core_stream(handle: Handle) -> NominalDatasetStream {
    let token = BearerToken::new(
        std::env::var("STAGING_BEARER_TOKEN")
            .expect("STAGING_BEARER_TOKEN environment variable not set")
            .as_str(),
    )
    .expect("Invalid token");

    let data_source_rid: ResourceIdentifier = std::str::FromStr::from_str(DATA_SOURCE_RID).unwrap();

    let unflushed_points = Arc::new(AtomicUsize::new(0));
    let opts = NominalStreamOpts::default();
    let consumer = GrpcStreamConsumer::new(
        STAGING_API_URL,
        token.as_str(),
        data_source_rid.to_string().as_str(),
        Arc::clone(&unflushed_points),
        handle,
        (),
        opts.max_reconnect_attempts,
        opts.grpc_stream_count,
        opts.grpc_max_inflight_frames,
        GrpcCompression::None,
    );
    NominalDatasetStream::new_with_consumer_shared(consumer, opts, unflushed_points)
}

pub fn file_consumer() -> ListeningWriteRequestConsumer<AvroFileConsumer> {
    let file_consumer = AvroFileConsumer::new(
        std::env::var("AVRO_DIR").unwrap_or("avro/".to_string()),
        Some(DATA_SOURCE_RID.to_string()),
        None,
    )
    .unwrap();

    ListeningWriteRequestConsumer::new(file_consumer, vec![Arc::new(LoggingListener)])
}
