use nominal_async_streaming::client::NominalApiClients;
use nominal_async_streaming::consumer::{
    AvroFileConsumer, ConsumerResult, ListeningWriteRequestConsumer, NominalCoreConsumer,
    WriteRequestConsumer,
};
use nominal_async_streaming::listener::LoggingListener;
use nominal_async_streaming::prelude::{
    BearerToken, PointsType, ResourceIdentifier, WriteRequestNominal,
};
use std::cmp::max;
use std::str::FromStr;
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use tokio::runtime::Handle;

pub static DATA_SOURCE_RID: &str =
    "ri.catalog.gov-staging.dataset.d61e3cf9-094b-4612-9c1d-619b48c335f9";

const STAGING_API_URL: &str = "https://api-staging.gov.nominal.io/api";

#[derive(Debug)]
pub struct FakeRequestConsumer(Duration);

impl WriteRequestConsumer for FakeRequestConsumer {
    fn consume(&self, _request: &WriteRequestNominal) -> ConsumerResult<()> {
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
    fn consume(&self, request: &WriteRequestNominal) -> ConsumerResult<()> {
        let total_points = request
            .series
            .iter()
            .map(
                |s| match s.points.as_ref().unwrap().points_type.as_ref().unwrap() {
                    PointsType::DoublePoints(dp) => dp.points.len(),
                    PointsType::StringPoints(sp) => sp.points.len(),
                    PointsType::IntegerPoints(ip) => ip.points.len(),
                    PointsType::Uint64Points(uint_p) => uint_p.points.len(),
                    PointsType::StructPoints(sp) => sp.points.len(),
                    PointsType::ArrayPoints(_) => panic!("array points not supported"),
                },
            )
            .reduce(|l, r| l + r)
            .unwrap_or_default();

        let sleep_duration = max(
            self.duration_per_point * (total_points as u32) + self.added_latency,
            self.min_time,
        );
        thread::sleep(sleep_duration);

        Ok(())
    }
}

pub fn core_consumer(
    handle: Handle,
) -> ListeningWriteRequestConsumer<NominalCoreConsumer<BearerToken>> {
    let token = BearerToken::new(
        std::env::var("STAGING_BEARER_TOKEN")
            .expect("STAGING_BEARER_TOKEN environment variable not set")
            .as_str(),
    )
    .expect("Invalid token");

    let data_source_rid = ResourceIdentifier::from_str(DATA_SOURCE_RID).unwrap();

    let core_consumer = NominalCoreConsumer::new(
        NominalApiClients::from_uri(STAGING_API_URL),
        handle,
        token.clone(),
        data_source_rid.clone(),
    );

    ListeningWriteRequestConsumer::new(core_consumer, vec![Arc::new(LoggingListener)])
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
