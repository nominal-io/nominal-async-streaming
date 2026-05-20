use std::collections::HashMap;
use std::fmt::Debug;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use std::time::Instant;
use std::time::UNIX_EPOCH;

use conjure_object::BearerToken;
use conjure_object::ResourceIdentifier;
use nominal_api::tonic::io::nominal::scout::api::proto::DoubleArrayPoint;
use nominal_api::tonic::io::nominal::scout::api::proto::DoublePoint;
use nominal_api::tonic::io::nominal::scout::api::proto::IntegerPoint;
use nominal_api::tonic::io::nominal::scout::api::proto::StringArrayPoint;
use nominal_api::tonic::io::nominal::scout::api::proto::StringPoint;
use nominal_api::tonic::io::nominal::scout::api::proto::StructPoint;
use nominal_api::tonic::io::nominal::scout::api::proto::Uint64Point;
use parking_lot::Condvar;
use parking_lot::Mutex;
use parking_lot::MutexGuard;
use tracing::debug;
use tracing::error;
use tracing::info;
use tracing::warn;

use crate::client::PRODUCTION_API_URL;
use crate::consumer::AvroFileConsumer;
use crate::consumer::DualWriteRequestConsumer;
use crate::consumer::ListeningWriteRequestConsumer;
use crate::consumer::RequestConsumerWithFallback;
use crate::consumer::WriteRequestConsumer;
use crate::consumer::grpc::GrpcCompression;
use crate::consumer::grpc::GrpcStreamConsumer;
use crate::listener::LoggingListener;
use crate::types::ChannelDescriptor;
use crate::types::ColumnarPoints;
use crate::types::ColumnarValues;
use crate::types::IntoPoints;
use crate::types::IntoTimestamp;
use crate::types::WriteRequest;
use crate::types::WriteSeries;

#[derive(Debug, Clone)]
pub struct NominalStreamOpts {
    pub max_points_per_record: usize,
    pub max_request_delay: Duration,
    pub max_buffered_requests: usize,
    pub request_dispatcher_tasks: usize,
    pub base_api_url: String,
    pub max_reconnect_attempts: u32,
    pub drain_timeout: Duration,
    /// Number of independent gRPC streams to open. Round-robin across all of them gives
    /// server-side parallelism matching `request_dispatcher_tasks` concurrent HTTP connections.
    pub grpc_stream_count: usize,
    /// Capacity of the per-stream async channel used to pipeline frames to the server.
    /// Higher values allow more frames to be in-flight simultaneously so the server
    /// can process them in parallel on its write executor (default: 32).
    pub grpc_max_inflight_frames: usize,
}

impl Default for NominalStreamOpts {
    fn default() -> Self {
        Self {
            max_points_per_record: 250_000,
            max_request_delay: Duration::from_millis(100),
            max_buffered_requests: 4,
            request_dispatcher_tasks: 8,
            base_api_url: PRODUCTION_API_URL.to_string(),
            max_reconnect_attempts: 2,
            drain_timeout: Duration::from_secs(60),
            grpc_stream_count: 1,
            grpc_max_inflight_frames: 32,
        }
    }
}

#[derive(Default)]
pub struct NominalDatasetStreamBuilder {
    stream_to_core: Option<(BearerToken, ResourceIdentifier, tokio::runtime::Handle)>,
    stream_to_file: Option<PathBuf>,
    file_fallback: Option<PathBuf>,
    listeners: Vec<Arc<dyn crate::listener::NominalStreamListener>>,
    opts: NominalStreamOpts,
}

impl Debug for NominalDatasetStreamBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NominalDatasetStreamBuilder")
            .field("stream_to_core", &self.stream_to_core.is_some())
            .field("stream_to_file", &self.stream_to_file)
            .field("file_fallback", &self.file_fallback)
            .field("listeners", &self.listeners.len())
            .finish()
    }
}

impl NominalDatasetStreamBuilder {
    pub fn new() -> Self {
        Self::default()
    }
}

impl NominalDatasetStreamBuilder {
    pub fn stream_to_core(
        self,
        bearer_token: BearerToken,
        dataset: ResourceIdentifier,
        handle: tokio::runtime::Handle,
    ) -> NominalDatasetStreamBuilder {
        NominalDatasetStreamBuilder {
            stream_to_core: Some((bearer_token, dataset, handle)),
            stream_to_file: self.stream_to_file,
            file_fallback: self.file_fallback,
            listeners: self.listeners,
            opts: self.opts,
        }
    }

    pub fn stream_to_file(mut self, file_path: impl Into<PathBuf>) -> Self {
        self.stream_to_file = Some(file_path.into());
        self
    }

    pub fn with_file_fallback(mut self, file_path: impl Into<PathBuf>) -> Self {
        self.file_fallback = Some(file_path.into());
        self
    }

    pub fn add_listener(
        mut self,
        listener: Arc<dyn crate::listener::NominalStreamListener>,
    ) -> Self {
        self.listeners.push(listener);
        self
    }

    pub fn with_listeners(
        mut self,
        listeners: Vec<Arc<dyn crate::listener::NominalStreamListener>>,
    ) -> Self {
        self.listeners = listeners;
        self
    }

    pub fn with_options(mut self, opts: NominalStreamOpts) -> Self {
        self.opts = opts;
        self
    }

    #[cfg(feature = "logging")]
    fn init_logging(self, directive: Option<&str>) -> Self {
        use tracing_subscriber::layer::SubscriberExt;
        use tracing_subscriber::util::SubscriberInitExt;

        // Build the filter, either from an explicit directive or the environment.
        let base = tracing_subscriber::EnvFilter::builder()
            .with_default_directive(tracing_subscriber::filter::LevelFilter::DEBUG.into());
        let env_filter = match directive {
            Some(d) => base.parse_lossy(d),
            None => base.from_env_lossy(),
        };

        let subscriber = tracing_subscriber::registry()
            .with(
                tracing_subscriber::fmt::layer()
                    .with_thread_ids(true)
                    .with_thread_names(true)
                    .with_line_number(true),
            )
            .with(env_filter);

        if let Err(error) = subscriber.try_init() {
            eprintln!("nominal streaming failed to enable logging: {error}");
        }

        self
    }

    #[cfg(feature = "logging")]
    pub fn enable_logging(self) -> Self {
        self.init_logging(None)
    }

    #[cfg(feature = "logging")]
    pub fn enable_logging_with_directive(self, log_directive: &str) -> Self {
        self.init_logging(Some(log_directive))
    }

    pub fn build(self) -> NominalDatasetStream {
        let file_consumer = self.file_consumer();
        let fallback_consumer = self.fallback_consumer();

        match (self.stream_to_core.as_ref(), &file_consumer, &fallback_consumer) {
            (None, None, _) => panic!("nominal dataset stream must either stream to file or core"),
            (Some(_), Some(_), Some(_)) => {
                panic!("must choose one of stream_to_file and file_fallback when streaming to core")
            }
            _ => {}
        }

        if let Some((bearer_token, dataset, handle)) = self.stream_to_core.clone() {
            let unflushed_points = Arc::new(AtomicUsize::new(0));
            match (file_consumer, fallback_consumer) {
                (None, None) => {
                    let core = GrpcStreamConsumer::new(
                        self.opts.base_api_url.as_str(),
                        bearer_token.as_str().to_string(),
                        dataset.to_string(),
                        Arc::clone(&unflushed_points),
                        handle,
                        (),
                        self.opts.max_reconnect_attempts,
                        self.opts.grpc_stream_count,
                        self.opts.grpc_max_inflight_frames,
                        GrpcCompression::None,
                    );
                    self.into_stream_shared(core, unflushed_points)
                }
                (None, Some(fallback)) => {
                    let core = GrpcStreamConsumer::new(
                        self.opts.base_api_url.as_str(),
                        bearer_token.as_str().to_string(),
                        dataset.to_string(),
                        Arc::clone(&unflushed_points),
                        handle,
                        fallback,
                        self.opts.max_reconnect_attempts,
                        self.opts.grpc_stream_count,
                        self.opts.grpc_max_inflight_frames,
                        GrpcCompression::None,
                    );
                    self.into_stream_shared(core, unflushed_points)
                }
                (Some(file), None) => {
                    let core = GrpcStreamConsumer::new(
                        self.opts.base_api_url.as_str(),
                        bearer_token.as_str().to_string(),
                        dataset.to_string(),
                        Arc::clone(&unflushed_points),
                        handle,
                        (),
                        self.opts.max_reconnect_attempts,
                        self.opts.grpc_stream_count,
                        self.opts.grpc_max_inflight_frames,
                        GrpcCompression::None,
                    );
                    self.into_stream_shared(DualWriteRequestConsumer::new(core, file), unflushed_points)
                }
                (Some(_), Some(_)) => unreachable!(),
            }
        } else {
            match (file_consumer, fallback_consumer) {
                (Some(file), None) => self.into_stream(file),
                (Some(file), Some(fallback)) => {
                    self.into_stream(RequestConsumerWithFallback::new(file, fallback))
                }
                _ => unreachable!(),
            }
        }
    }

    fn dataset_rid(&self) -> Option<ResourceIdentifier> {
        self.stream_to_core.as_ref().map(|(_, rid, _)| rid.clone())
    }

    fn file_consumer(&self) -> Option<AvroFileConsumer> {
        self.stream_to_file.as_ref().map(|path| {
            AvroFileConsumer::new_with_full_path(path, true, self.dataset_rid()).unwrap()
        })
    }

    fn fallback_consumer(&self) -> Option<AvroFileConsumer> {
        self.file_fallback.as_ref().map(|path| {
            AvroFileConsumer::new_with_full_path(path, true, self.dataset_rid()).unwrap()
        })
    }

    fn into_stream<C: WriteRequestConsumer + 'static>(self, consumer: C) -> NominalDatasetStream {
        let unflushed_points = Arc::new(AtomicUsize::new(0));
        self.into_stream_shared(consumer, unflushed_points)
    }

    fn into_stream_shared<C: WriteRequestConsumer + 'static>(
        self,
        consumer: C,
        unflushed_points: Arc<AtomicUsize>,
    ) -> NominalDatasetStream {
        let mut listeners = self.listeners;
        listeners.push(Arc::new(LoggingListener));
        let listening_consumer = ListeningWriteRequestConsumer::new(consumer, listeners);
        NominalDatasetStream::new_with_consumer_shared(listening_consumer, self.opts, unflushed_points)
    }
}

// for backcompat, new code should use NominalDatasetStream
#[deprecated]
pub type NominalDatasourceStream = NominalDatasetStream;

pub struct NominalDatasetStream {
    opts: NominalStreamOpts,
    running: Arc<AtomicBool>,
    unflushed_points: Arc<AtomicUsize>,
    /// Set to `true` if any `consume()` call returned an error.
    /// Not SemVer-stable — intended for tests and benchmarks.
    pub had_errors: Arc<AtomicBool>,
    primary_buffer: Arc<SeriesBuffer>,
    secondary_buffer: Arc<SeriesBuffer>,
    primary_handle: thread::JoinHandle<()>,
    secondary_handle: thread::JoinHandle<()>,
    /// Records the total time spent processing batches on background threads.
    ///
    /// This field is only available when the `instrument` feature is enabled.
    /// This field is *not* SemVer-compliant -- it may be removed during a minor version bump.
    /// This is intended only for use in benchmarks.
    #[cfg(feature = "instrument")]
    pub batch_processor_ns: Arc<AtomicU64>,
    /// Records the total time dispatching batched points on background threads.
    ///
    /// This field is only available when the `instrument` feature is enabled.
    /// This field is *not* SemVer-compliant -- it may be removed during a minor version bump.
    /// This is intended only for use in benchmarks.
    #[cfg(feature = "instrument")]
    pub dispatcher_ns: Arc<AtomicU64>,
}

impl NominalDatasetStream {
    pub fn builder() -> NominalDatasetStreamBuilder {
        NominalDatasetStreamBuilder::new()
    }

    pub fn new_with_consumer<C: WriteRequestConsumer + 'static>(
        consumer: C,
        opts: NominalStreamOpts,
    ) -> Self {
        Self::new_with_consumer_shared(consumer, opts, Arc::new(AtomicUsize::new(0)))
    }

    pub fn new_with_consumer_shared<C: WriteRequestConsumer + 'static>(
        consumer: C,
        opts: NominalStreamOpts,
        unflushed_points: Arc<AtomicUsize>,
    ) -> Self {
        let primary_buffer = Arc::new(SeriesBuffer::new(opts.max_points_per_record));
        let secondary_buffer = Arc::new(SeriesBuffer::new(opts.max_points_per_record));

        let (request_tx, request_rx) =
            crossbeam_channel::bounded::<(WriteRequest, usize)>(opts.max_buffered_requests);

        let running = Arc::new(AtomicBool::new(true));
        let had_errors = Arc::new(AtomicBool::new(false));

        #[cfg(feature = "instrument")]
        let batch_processor_ns = Arc::new(AtomicU64::new(0));
        #[cfg(feature = "instrument")]
        let dispatcher_ns = Arc::new(AtomicU64::new(0));

        let primary_handle = thread::Builder::new()
            .name("nmstream_primary".to_string())
            .spawn({
                let points_buffer = Arc::clone(&primary_buffer);
                let running = running.clone();
                let tx = request_tx.clone();
                let max_per_chunk = opts.max_points_per_record;
                #[cfg(feature = "instrument")]
                let bp_ns = Arc::clone(&batch_processor_ns);
                move || {
                    batch_processor(
                        running,
                        points_buffer,
                        tx,
                        opts.max_request_delay,
                        max_per_chunk,
                        #[cfg(feature = "instrument")]
                        bp_ns,
                    );
                }
            })
            .unwrap();

        let secondary_handle = thread::Builder::new()
            .name("nmstream_secondary".to_string())
            .spawn({
                let secondary_buffer = Arc::clone(&secondary_buffer);
                let running = running.clone();
                let max_per_chunk = opts.max_points_per_record;
                #[cfg(feature = "instrument")]
                let bp_ns = Arc::clone(&batch_processor_ns);
                move || {
                    batch_processor(
                        running,
                        secondary_buffer,
                        request_tx,
                        opts.max_request_delay,
                        max_per_chunk,
                        #[cfg(feature = "instrument")]
                        bp_ns,
                    );
                }
            })
            .unwrap();

        let consumer = Arc::new(consumer);

        for i in 0..opts.request_dispatcher_tasks {
            thread::Builder::new()
                .name(format!("nmstream_dispatch_{i}"))
                .spawn({
                    let running = Arc::clone(&running);
                    let unflushed_points = Arc::clone(&unflushed_points);
                    let had_errors = Arc::clone(&had_errors);
                    let rx = request_rx.clone();
                    let consumer = consumer.clone();
                    #[cfg(feature = "instrument")]
                    let disp_ns = Arc::clone(&dispatcher_ns);
                    move || {
                        debug!("starting request dispatcher #{}", i);
                        request_dispatcher(
                            running,
                            unflushed_points,
                            had_errors,
                            rx,
                            consumer,
                            #[cfg(feature = "instrument")]
                            disp_ns,
                        );
                    }
                })
                .unwrap();
        }

        NominalDatasetStream {
            opts,
            running,
            unflushed_points,
            had_errors,
            primary_buffer,
            secondary_buffer,
            primary_handle,
            secondary_handle,
            #[cfg(feature = "instrument")]
            batch_processor_ns,
            #[cfg(feature = "instrument")]
            dispatcher_ns,
        }
    }

    /// Blocks until all previously enqueued points have been acknowledged by the consumer.
    ///
    /// Unlike dropping the stream, this does not stop the background threads, so the stream
    /// remains usable after `flush` returns. Primarily useful in benchmarks that reuse one
    /// stream across multiple criterion iterations.
    pub fn flush(&self) {
        let deadline = Instant::now() + self.opts.drain_timeout;
        loop {
            if self.unflushed_points.load(Ordering::Acquire) == 0 {
                return;
            }
            if Instant::now() >= deadline {
                warn!("flush timed out with unflushed points remaining");
                return;
            }
            thread::sleep(Duration::from_millis(1));
        }
    }

    pub fn double_writer(&self, channel_descriptor: ChannelDescriptor) -> NominalDoubleWriter<'_> {
        NominalDoubleWriter {
            writer: NominalChannelWriter::new(self, channel_descriptor),
        }
    }

    pub fn string_writer(&self, channel_descriptor: ChannelDescriptor) -> NominalStringWriter<'_> {
        NominalStringWriter {
            writer: NominalChannelWriter::new(self, channel_descriptor),
        }
    }

    pub fn integer_writer(
        &self,
        channel_descriptor: ChannelDescriptor,
    ) -> NominalIntegerWriter<'_> {
        NominalIntegerWriter {
            writer: NominalChannelWriter::new(self, channel_descriptor),
        }
    }

    pub fn uint64_writer(&self, channel_descriptor: ChannelDescriptor) -> NominalUint64Writer<'_> {
        NominalUint64Writer {
            writer: NominalChannelWriter::new(self, channel_descriptor),
        }
    }

    pub fn struct_writer(&self, channel_descriptor: ChannelDescriptor) -> NominalStructWriter<'_> {
        NominalStructWriter {
            writer: NominalChannelWriter::new(self, channel_descriptor),
        }
    }

    pub fn double_array_writer(
        &self,
        channel_descriptor: ChannelDescriptor,
    ) -> NominalDoubleArrayWriter<'_> {
        NominalDoubleArrayWriter {
            writer: NominalChannelWriter::new(self, channel_descriptor),
        }
    }

    pub fn string_array_writer(
        &self,
        channel_descriptor: ChannelDescriptor,
    ) -> NominalStringArrayWriter<'_> {
        NominalStringArrayWriter {
            writer: NominalChannelWriter::new(self, channel_descriptor),
        }
    }

    pub fn enqueue(&self, channel_descriptor: &ChannelDescriptor, new_points: impl IntoPoints) {
        let new_points = new_points.into_columnar();
        let new_count = new_points.timestamps_ns.len();

        self.when_capacity(new_count, |mut sb| {
            sb.extend(channel_descriptor, new_points)
        });
    }

    fn when_capacity(&self, new_count: usize, callback: impl FnOnce(SeriesBufferGuard)) {
        self.unflushed_points
            .fetch_add(new_count, Ordering::Release);

        if self.primary_buffer.has_capacity(new_count) {
            debug!("adding {} points to primary buffer", new_count);
            callback(self.primary_buffer.lock());
        } else if self.secondary_buffer.has_capacity(new_count) {
            // primary buffer is definitely full
            self.primary_handle.thread().unpark();
            debug!("adding {} points to secondary buffer", new_count);
            callback(self.secondary_buffer.lock());
        } else {
            let buf = if self.primary_buffer < self.secondary_buffer {
                info!("waiting for primary buffer to flush to append {new_count} points...");
                self.primary_handle.thread().unpark();
                &self.primary_buffer
            } else {
                info!("waiting for secondary buffer to flush to append {new_count} points...");
                self.secondary_handle.thread().unpark();
                &self.secondary_buffer
            };

            buf.on_notify(callback);
        }
    }
}

pub struct NominalChannelWriter<'ds, T>
where
    Vec<T>: IntoPoints,
{
    channel: ChannelDescriptor,
    stream: &'ds NominalDatasetStream,
    last_flushed_at: Instant,
    unflushed: Vec<T>,
}

impl<T> NominalChannelWriter<'_, T>
where
    Vec<T>: IntoPoints,
{
    fn new(
        stream: &NominalDatasetStream,
        channel: ChannelDescriptor,
    ) -> NominalChannelWriter<'_, T> {
        NominalChannelWriter {
            channel,
            stream,
            last_flushed_at: Instant::now(),
            unflushed: vec![],
        }
    }

    fn push_point(&mut self, point: T) {
        self.unflushed.push(point);
        if self.unflushed.len() >= self.stream.opts.max_points_per_record
            || self.last_flushed_at.elapsed() > self.stream.opts.max_request_delay
        {
            debug!(
                "conditionally flushing {:?}, ({} points, {:?} since last)",
                self.channel,
                self.unflushed.len(),
                self.last_flushed_at.elapsed()
            );
            self.flush();
        }
    }

    fn flush(&mut self) {
        if self.unflushed.is_empty() {
            return;
        }
        info!(
            "flushing writer for {:?} with {} points",
            self.channel,
            self.unflushed.len()
        );
        self.stream.when_capacity(self.unflushed.len(), |mut buf| {
            let to_flush: Vec<T> = self.unflushed.drain(..).collect();
            buf.extend(&self.channel, to_flush);
            self.last_flushed_at = Instant::now();
        })
    }
}

impl<T> Drop for NominalChannelWriter<'_, T>
where
    Vec<T>: IntoPoints,
{
    fn drop(&mut self) {
        info!("flushing then dropping writer for: {:?}", self.channel);
        self.flush();
    }
}

pub struct NominalDoubleWriter<'ds> {
    writer: NominalChannelWriter<'ds, DoublePoint>,
}

impl NominalDoubleWriter<'_> {
    pub fn push(&mut self, timestamp: impl IntoTimestamp, value: f64) {
        self.writer.push_point(DoublePoint {
            timestamp: Some(timestamp.into_timestamp()),
            value,
        });
    }
}

pub struct NominalIntegerWriter<'ds> {
    writer: NominalChannelWriter<'ds, IntegerPoint>,
}

impl NominalIntegerWriter<'_> {
    pub fn push(&mut self, timestamp: impl IntoTimestamp, value: i64) {
        self.writer.push_point(IntegerPoint {
            timestamp: Some(timestamp.into_timestamp()),
            value,
        });
    }
}

pub struct NominalUint64Writer<'ds> {
    writer: NominalChannelWriter<'ds, Uint64Point>,
}

impl NominalUint64Writer<'_> {
    pub fn push(&mut self, timestamp: impl IntoTimestamp, value: u64) {
        self.writer.push_point(Uint64Point {
            timestamp: Some(timestamp.into_timestamp()),
            value,
        });
    }
}

pub struct NominalStringWriter<'ds> {
    writer: NominalChannelWriter<'ds, StringPoint>,
}

impl NominalStringWriter<'_> {
    pub fn push(&mut self, timestamp: impl IntoTimestamp, value: impl Into<String>) {
        self.writer.push_point(StringPoint {
            timestamp: Some(timestamp.into_timestamp()),
            value: value.into(),
        });
    }
}

pub struct NominalStructWriter<'ds> {
    writer: NominalChannelWriter<'ds, StructPoint>,
}

impl NominalStructWriter<'_> {
    pub fn push(&mut self, timestamp: impl IntoTimestamp, value: impl Into<String>) {
        self.writer.push_point(StructPoint {
            timestamp: Some(timestamp.into_timestamp()),
            json_string: value.into(),
        });
    }
}

pub struct NominalDoubleArrayWriter<'ds> {
    writer: NominalChannelWriter<'ds, DoubleArrayPoint>,
}

impl NominalDoubleArrayWriter<'_> {
    pub fn push(&mut self, timestamp: impl IntoTimestamp, value: Vec<f64>) {
        self.writer.push_point(DoubleArrayPoint {
            timestamp: Some(timestamp.into_timestamp()),
            value,
        });
    }
}

pub struct NominalStringArrayWriter<'ds> {
    writer: NominalChannelWriter<'ds, StringArrayPoint>,
}

impl NominalStringArrayWriter<'_> {
    pub fn push(
        &mut self,
        timestamp: impl IntoTimestamp,
        value: impl IntoIterator<Item = impl Into<String>>,
    ) {
        self.writer.push_point(StringArrayPoint {
            timestamp: Some(timestamp.into_timestamp()),
            value: value.into_iter().map(Into::into).collect(),
        });
    }
}

struct SeriesBuffer {
    points: Mutex<HashMap<ChannelDescriptor, ColumnarPoints>>,
    /// The total number of data points in the buffer.
    ///
    /// To ensure that `count` stays in sync with the contents of the `HashMap`,
    /// only update `count` through the `SeriesBufferGuard`.
    count: AtomicUsize,
    flush_time: AtomicU64,
    condvar: Condvar,
    max_capacity: usize,
}

struct SeriesBufferGuard<'sb> {
    sb: MutexGuard<'sb, HashMap<ChannelDescriptor, ColumnarPoints>>,
    count: &'sb AtomicUsize,
}

impl SeriesBufferGuard<'_> {
    fn extend(&mut self, channel_descriptor: &ChannelDescriptor, points: impl IntoPoints) {
        let new = points.into_columnar();
        let n = new.timestamps_ns.len();
        if let Some(existing) = self.sb.get_mut(channel_descriptor) {
            existing.timestamps_ns.extend(new.timestamps_ns);
            match (&mut existing.values, new.values) {
                (ColumnarValues::Doubles(e), ColumnarValues::Doubles(n)) => e.extend(n),
                (ColumnarValues::Strings(e), ColumnarValues::Strings(n)) => e.extend(n),
                (ColumnarValues::Integers(e), ColumnarValues::Integers(n)) => e.extend(n),
                (ColumnarValues::Uint64s(e), ColumnarValues::Uint64s(n)) => e.extend(n),
                (ColumnarValues::Structs(e), ColumnarValues::Structs(n)) => e.extend(n),
                (ColumnarValues::DoubleArrays(e), ColumnarValues::DoubleArrays(n)) => e.extend(n),
                (ColumnarValues::StringArrays(e), ColumnarValues::StringArrays(n)) => e.extend(n),
                _ => {} // type mismatch: discard new points
            }
        } else {
            self.sb.insert(channel_descriptor.clone(), new);
        }
        self.count.fetch_add(n, Ordering::Relaxed);
    }
}

impl PartialEq for SeriesBuffer {
    fn eq(&self, other: &Self) -> bool {
        self.flush_time.load(Ordering::Acquire) == other.flush_time.load(Ordering::Acquire)
    }
}

impl PartialOrd for SeriesBuffer {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        let flush_time = self.flush_time.load(Ordering::Acquire);
        let other_flush_time = other.flush_time.load(Ordering::Acquire);
        flush_time.partial_cmp(&other_flush_time)
    }
}

impl SeriesBuffer {
    fn new(capacity: usize) -> Self {
        Self {
            points: Mutex::new(HashMap::new()),
            count: AtomicUsize::new(0),
            flush_time: AtomicU64::new(0),
            condvar: Condvar::new(),
            max_capacity: capacity,
        }
    }

    /// Checks if the buffer has enough capacity to add new points.
    /// Note that the buffer can be larger than MAX_POINTS_PER_RECORD if a single batch of points
    /// larger than MAX_POINTS_PER_RECORD is inserted while the buffer is empty. This avoids needing
    /// to handle splitting batches of points across multiple requests.
    fn has_capacity(&self, new_points_count: usize) -> bool {
        let count = self.count.load(Ordering::Acquire);
        count == 0 || count + new_points_count <= self.max_capacity
    }

    fn lock(&self) -> SeriesBufferGuard<'_> {
        SeriesBufferGuard {
            sb: self.points.lock(),
            count: &self.count,
        }
    }

    fn take(&self) -> (usize, Vec<WriteSeries>) {
        let mut points = self.lock();
        self.flush_time.store(
            UNIX_EPOCH.elapsed().unwrap().as_nanos() as u64,
            Ordering::Release,
        );
        let result = points
            .sb
            .drain()
            .map(|(ChannelDescriptor { name, tags }, columnar)| WriteSeries {
                channel: name,
                tags: tags.map(|t| t.into_iter().collect()).unwrap_or_default(),
                points: columnar,
            })
            .collect();
        let result_count = points
            .count
            .fetch_update(Ordering::Release, Ordering::Acquire, |_| Some(0))
            .unwrap();
        (result_count, result)
    }

    fn is_empty(&self) -> bool {
        self.count() == 0
    }

    fn count(&self) -> usize {
        self.count.load(Ordering::Acquire)
    }

    fn on_notify(&self, on_notify: impl FnOnce(SeriesBufferGuard)) {
        let mut points_lock = self.points.lock();
        // concurrency bug without this - the buffer could have been emptied since we
        // checked the count, so this will wait forever & block any new points from entering
        if !points_lock.is_empty() {
            self.condvar.wait(&mut points_lock);
        } else {
            debug!("buffer emptied since last check, skipping condvar wait");
        }
        on_notify(SeriesBufferGuard {
            sb: points_lock,
            count: &self.count,
        });
    }

    fn notify(&self) -> bool {
        self.condvar.notify_one()
    }
}

/// Split a WriteRequest whose total points exceed `max_per_chunk` into multiple smaller
/// WriteRequests. Each chunk contains at most `max_per_chunk` points drawn from a single
/// series. This prevents huge individual gRPC messages when a single enqueue exceeds
/// `max_points_per_record` (which the SeriesBuffer allows when the buffer starts empty).
fn chunk_write_request(request: WriteRequest, max_per_chunk: usize) -> Vec<(WriteRequest, usize)> {
    let mut chunks = Vec::new();
    for series in request.series {
        let n = series.points.timestamps_ns.len();
        let mut start = 0;
        while start < n {
            let end = (start + max_per_chunk).min(n);
            let cnt = end - start;
            let slice_values = match &series.points.values {
                ColumnarValues::Doubles(v) => ColumnarValues::Doubles(v[start..end].to_vec()),
                ColumnarValues::Strings(v) => ColumnarValues::Strings(v[start..end].to_vec()),
                ColumnarValues::Integers(v) => ColumnarValues::Integers(v[start..end].to_vec()),
                ColumnarValues::Uint64s(v) => ColumnarValues::Uint64s(v[start..end].to_vec()),
                ColumnarValues::Structs(v) => ColumnarValues::Structs(v[start..end].to_vec()),
                ColumnarValues::DoubleArrays(v) => ColumnarValues::DoubleArrays(v[start..end].to_vec()),
                ColumnarValues::StringArrays(v) => ColumnarValues::StringArrays(v[start..end].to_vec()),
            };
            chunks.push((
                WriteRequest {
                    series: vec![WriteSeries {
                        channel: series.channel.clone(),
                        tags: series.tags.clone(),
                        points: ColumnarPoints {
                            timestamps_ns: series.points.timestamps_ns[start..end].to_vec(),
                            values: slice_values,
                        },
                    }],
                },
                cnt,
            ));
            start = end;
        }
    }
    chunks
}

fn batch_processor(
    running: Arc<AtomicBool>,
    points_buffer: Arc<SeriesBuffer>,
    request_chan: crossbeam_channel::Sender<(WriteRequest, usize)>,
    max_request_delay: Duration,
    max_per_chunk: usize,
    #[cfg(feature = "instrument")] bp_ns: Arc<AtomicU64>,
) {
    loop {
        debug!("starting processor loop");
        if points_buffer.is_empty() {
            if !running.load(Ordering::Acquire) {
                debug!("batch processor thread exiting due to running flag");
                drop(request_chan);
                break;
            } else {
                debug!("empty points buffer, waiting");
                thread::park_timeout(max_request_delay);
            }
            continue;
        }

        #[cfg(feature = "instrument")]
        let t = Instant::now();

        let (point_count, series) = points_buffer.take();

        if points_buffer.notify() {
            debug!("notified one waiting thread after clearing points buffer");
        }

        let write_request = WriteRequest { series };
        let chunks = if point_count > max_per_chunk {
            chunk_write_request(write_request, max_per_chunk)
        } else {
            vec![(write_request, point_count)]
        };

        for (chunk, cnt) in chunks {
            if request_chan.is_full() {
                debug!("ready to queue request but request channel is full");
            }
            if request_chan.send((chunk, cnt)).is_err() {
                error!("failed to send request to dispatcher");
            }
        }
        debug!("queued request(s) for processing");

        #[cfg(feature = "instrument")]
        bp_ns.fetch_add(t.elapsed().as_nanos() as u64, Ordering::Relaxed);

        thread::park_timeout(max_request_delay);
    }
    debug!("batch processor thread exiting");
}

impl Drop for NominalDatasetStream {
    fn drop(&mut self) {
        debug!("starting drop for NominalDatasetStream");
        self.running.store(false, Ordering::Release);
        self.primary_handle.thread().unpark();
        self.secondary_handle.thread().unpark();
        let deadline = Instant::now() + self.opts.drain_timeout;
        loop {
            let count = self.unflushed_points.load(Ordering::Acquire);
            if count == 0 {
                break;
            }
            if Instant::now() >= deadline {
                warn!("drop timed out with {count} unflushed points");
                break;
            }
            debug!(
                "waiting for all points to be flushed before dropping stream, {count} points remaining",
            );
            thread::sleep(Duration::from_millis(1));
        }
    }
}

fn request_dispatcher<C: WriteRequestConsumer + 'static>(
    running: Arc<AtomicBool>,
    unflushed_points: Arc<AtomicUsize>,
    had_errors: Arc<AtomicBool>,
    request_rx: crossbeam_channel::Receiver<(WriteRequest, usize)>,
    consumer: Arc<C>,
    #[cfg(feature = "instrument")] disp_ns: Arc<AtomicU64>,
) {
    let mut total_request_time = 0;
    loop {
        match request_rx.recv() {
            Ok((request, point_count)) => {
                debug!("received writerequest from channel");
                let req_start = Instant::now();
                // Arc created here so alloc and free are both on this dispatcher thread,
                // avoiding cross-thread deallocation overhead.
                match consumer.consume(Arc::new(request)) {
                    Ok(_) => {
                        let time = req_start.elapsed().as_millis();
                        debug!("request of {} points sent in {} ms", point_count, time);
                        total_request_time += time as u64;
                    }
                    Err(e) => {
                        error!("Failed to send request: {e:?}");
                        had_errors.store(true, Ordering::Release);
                    }
                }
                #[cfg(feature = "instrument")]
                disp_ns.fetch_add(req_start.elapsed().as_nanos() as u64, Ordering::Relaxed);
                if !consumer.manages_unflushed_points() {
                    unflushed_points.fetch_sub(point_count, Ordering::Release);
                }

                if unflushed_points.load(Ordering::Acquire) == 0 && !running.load(Ordering::Acquire)
                {
                    info!("all points flushed, closing dispatcher thread");
                    // notify the processor thread that all points have been flushed
                    drop(request_rx);
                    break;
                }
            }
            Err(e) => {
                debug!("request channel closed, exiting dispatcher thread. info: '{e}'");
                break;
            }
        }
    }
    debug!(
        "request dispatcher thread exiting. total request time: {}",
        total_request_time
    );
}
