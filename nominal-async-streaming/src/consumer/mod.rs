use std::error::Error;
use std::fmt::Debug;
use std::fmt::Formatter;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::LazyLock;

use apache_avro::types::Record;
use apache_avro::types::Value;
use conjure_object::ResourceIdentifier;
use parking_lot::Mutex;
use tracing::warn;

use crate::listener::NominalStreamListener;
use crate::types::ColumnarPoints;
use crate::types::ColumnarValues;
use crate::types::WriteRequest;
use crate::types::WriteSeries;

pub mod grpc;

#[derive(Debug, thiserror::Error)]
pub enum ConsumerError {
    #[error("io error: {0}")]
    IoError(#[from] std::io::Error),
    #[error("avro error: {0}")]
    AvroError(#[from] Box<apache_avro::Error>),
    #[error("No auth token provided. Please make sure you're authenticated.")]
    MissingTokenError,
    #[error("request error: {0}")]
    RequestError(String),
    #[error("consumer error occurred: {0}")]
    GenericConsumerError(#[from] Box<dyn Error + Send + Sync>),
}

pub type ConsumerResult<T> = Result<T, ConsumerError>;

pub trait WriteRequestConsumer: Send + Sync + Debug {
    fn consume(&self, request: Arc<WriteRequest>) -> ConsumerResult<()>;

    /// Returns `true` if this consumer decrements `unflushed_points` itself (via async ack).
    /// When `true`, the dispatcher skips its own `unflushed_points.fetch_sub()`.
    fn manages_unflushed_points(&self) -> bool {
        false
    }
}

const DEFAULT_FILE_PREFIX: &str = "nominal_stream";

pub const DATASET_RID_METADATA_KEY: &str = "nominal.dataset_rid";

pub static CORE_SCHEMA_STR: &str = r#"{
  "type": "record",
  "name": "AvroStream",
  "namespace": "io.nominal.ingest",
  "fields": [
      {
          "name": "channel",
          "type": "string",
          "doc": "Channel/series name (e.g., 'vehicle_id', 'col_1', 'temperature')"
      },
      {
          "name": "timestamps",
          "type": {"type": "array", "items": "long"},
          "doc": "Array of Unix timestamps in nanoseconds"
      },
      {
          "name": "values",
          "type": {"type": "array", "items": [
              "double",
              "string",
              "long",
              {"type": "record", "name": "DoubleArray", "fields": [{"name": "items", "type": {"type": "array", "items": "double"}}]},
              {"type": "record", "name": "StringArray", "fields": [{"name": "items", "type": {"type": "array", "items": "string"}}]},
              {"type": "record", "name": "JsonStruct", "fields": [{"name": "json", "type": "string"}]}
          ]},
          "doc": "Array of values. Can be doubles, longs, strings, arrays, or JSON structs"
      },
      {
          "name": "tags",
          "type": {"type": "map", "values": "string"},
          "default": {},
          "doc": "Key-value metadata tags"
      }
  ]
}
"#;

pub static CORE_AVRO_SCHEMA: LazyLock<apache_avro::Schema> = LazyLock::new(|| {
    let json = serde_json::from_str(CORE_SCHEMA_STR).expect("Failed to parse JSON schema");
    apache_avro::Schema::parse(&json).expect("Failed to parse Avro schema")
});

#[derive(Clone)]
pub struct AvroFileConsumer {
    writer: Arc<Mutex<apache_avro::Writer<'static, std::fs::File>>>,
    path: PathBuf,
}

impl Debug for AvroFileConsumer {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AvroFileConsumer")
            .field("path", &self.path)
            .finish()
    }
}

impl AvroFileConsumer {
    pub fn new(
        directory: impl Into<PathBuf>,
        file_prefix: Option<String>,
        dataset_rid: Option<ResourceIdentifier>,
    ) -> std::io::Result<Self> {
        let datetime = chrono::Utc::now().format("%Y%m%d_%H%M%S").to_string();
        let prefix = file_prefix.unwrap_or_else(|| DEFAULT_FILE_PREFIX.to_string());
        let filename = format!("{prefix}_{datetime}.avro");
        let directory = directory.into();
        let full_path = directory.join(&filename);

        Self::new_with_full_path(full_path, true, dataset_rid)
    }

    /// Opens `file_path` for writing and wraps it in an avro `Writer`.
    ///
    /// If `overwrite` is true and the path already exists, its prior contents
    /// are discarded. Truncation is required when reusing a path: the avro
    /// container format is single-header-and-blocks, so opening a longer
    /// existing file without truncating would leave leftover bytes from the
    /// previous run past the new content's end and produce a corrupt reader
    /// stream.
    ///
    /// If `overwrite` is false and the path already exists, an
    /// `io::ErrorKind::AlreadyExists` error is returned and no file is
    /// touched. This is the safe choice when the caller does not want to
    /// silently destroy prior data.
    ///
    /// If `dataset_rid` is provided, it is written to the avro file's user
    /// metadata under the `nominal.dataset_rid` key so downstream readers
    /// can identify the dataset the file belongs to.
    pub fn new_with_full_path(
        file_path: impl Into<PathBuf>,
        overwrite: bool,
        dataset_rid: Option<ResourceIdentifier>,
    ) -> std::io::Result<Self> {
        let path = file_path.into();
        std::fs::create_dir_all(path.parent().unwrap_or(&path))?;
        let mut options = std::fs::OpenOptions::new();
        options.write(true);
        if overwrite {
            options.create(true).truncate(true);
        } else {
            options.create_new(true);
        }
        let file = options.open(&path)?;

        let mut writer = apache_avro::Writer::builder()
            .schema(&CORE_AVRO_SCHEMA)
            .writer(file)
            .codec(apache_avro::Codec::Snappy)
            .build();

        if let Some(rid) = dataset_rid {
            writer
                .add_user_metadata(DATASET_RID_METADATA_KEY.to_string(), rid.to_string())
                .map_err(|e| {
                    std::io::Error::other(format!("failed to write avro metadata: {e}"))
                })?;
        }

        Ok(Self {
            writer: Arc::new(Mutex::new(writer)),
            path,
        })
    }

    fn append_series(&self, series: &[WriteSeries]) -> ConsumerResult<()> {
        let mut records: Vec<Record> = Vec::new();
        for s in series {
            let (timestamps, values) = columnar_to_avro(&s.points);
            let mut record = Record::new(&CORE_AVRO_SCHEMA).expect("Failed to create Avro record");
            record.put("channel", s.channel.clone());
            record.put("timestamps", Value::Array(timestamps));
            record.put("values", Value::Array(values));
            record.put("tags", s.tags.clone());
            records.push(record);
        }

        self.writer
            .lock()
            .extend(records)
            .map_err(|e| ConsumerError::AvroError(Box::new(e)))?;

        Ok(())
    }
}

fn columnar_to_avro(points: &ColumnarPoints) -> (Vec<Value>, Vec<Value>) {
    let timestamps = points
        .timestamps_ns
        .iter()
        .map(|&ns| Value::Long(ns))
        .collect();
    let values = match &points.values {
        ColumnarValues::Doubles(v) => v
            .iter()
            .map(|&d| Value::Union(0, Box::new(Value::Double(d))))
            .collect(),
        ColumnarValues::Strings(v) => v
            .iter()
            .map(|s| Value::Union(1, Box::new(Value::String(s.clone()))))
            .collect(),
        ColumnarValues::Integers(v) => v
            .iter()
            .map(|&i| Value::Union(2, Box::new(Value::Long(i))))
            .collect(),
        ColumnarValues::DoubleArrays(v) => v
            .iter()
            .map(|arr| {
                let items: Vec<Value> = arr.iter().map(|&d| Value::Double(d)).collect();
                Value::Union(
                    3,
                    Box::new(Value::Record(vec![(
                        "items".to_string(),
                        Value::Array(items),
                    )])),
                )
            })
            .collect(),
        ColumnarValues::StringArrays(v) => v
            .iter()
            .map(|arr| {
                let items: Vec<Value> = arr.iter().map(|s| Value::String(s.clone())).collect();
                Value::Union(
                    4,
                    Box::new(Value::Record(vec![(
                        "items".to_string(),
                        Value::Array(items),
                    )])),
                )
            })
            .collect(),
        ColumnarValues::Structs(v) => v
            .iter()
            .map(|s| {
                Value::Union(
                    5,
                    Box::new(Value::Record(vec![(
                        "json".to_string(),
                        Value::String(s.clone()),
                    )])),
                )
            })
            .collect(),
        ColumnarValues::Uint64s(v) => v
            .iter()
            .map(|&u| Value::Union(2, Box::new(Value::Long(u as i64))))
            .collect(),
    };
    (timestamps, values)
}

impl WriteRequestConsumer for AvroFileConsumer {
    fn consume(&self, request: Arc<WriteRequest>) -> ConsumerResult<()> {
        self.append_series(&request.series)?;
        Ok(())
    }
}

impl Drop for AvroFileConsumer {
    /// Defensive flush-on-drop. In normal operation, records reach disk via
    /// `append_series` → `apache_avro::Writer::extend`, which flushes at the
    /// end of every call. But `apache_avro::Writer` itself does not flush on
    /// drop, so any code path that bypasses `extend` (e.g. a direct
    /// `Writer::append`, or a future writer call that forgets to flush) would
    /// silently lose buffered records when the consumer goes out of scope.
    /// This impl makes that failure mode impossible regardless of how the
    /// inner writer is driven.
    fn drop(&mut self) {
        if let Err(e) = self.writer.lock().flush() {
            warn!(
                "failed to flush avro writer for {:?} on drop: {e:?}",
                self.path
            );
        }
    }
}

#[derive(Clone)]
pub struct RequestConsumerWithFallback<P, F>
where
    P: WriteRequestConsumer,
    F: WriteRequestConsumer,
{
    primary: P,
    fallback: F,
}

impl<P, F> RequestConsumerWithFallback<P, F>
where
    P: WriteRequestConsumer,
    F: WriteRequestConsumer,
{
    pub fn new(primary: P, fallback: F) -> Self {
        Self { primary, fallback }
    }
}

impl<P, F> Debug for RequestConsumerWithFallback<P, F>
where
    F: Send + Sync + WriteRequestConsumer,
    P: Send + Sync + WriteRequestConsumer,
{
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RequestConsumerWithFallback")
            .field("primary", &self.primary)
            .field("fallback", &self.fallback)
            .finish()
    }
}

#[derive(Debug, Clone)]
pub struct DualWriteRequestConsumer<P, S>
where
    P: WriteRequestConsumer,
    S: WriteRequestConsumer,
{
    primary: P,
    secondary: S,
}

impl<P, S> DualWriteRequestConsumer<P, S>
where
    P: WriteRequestConsumer,
    S: WriteRequestConsumer,
{
    pub fn new(primary: P, secondary: S) -> Self {
        Self { primary, secondary }
    }
}

impl<P, S> WriteRequestConsumer for DualWriteRequestConsumer<P, S>
where
    P: WriteRequestConsumer + Send + Sync,
    S: WriteRequestConsumer + Send + Sync,
{
    fn consume(&self, request: Arc<WriteRequest>) -> ConsumerResult<()> {
        let primary_result = self.primary.consume(Arc::clone(&request));
        let secondary_result = self.secondary.consume(request);
        if let Err(e) = &primary_result {
            warn!("Sending request to primary consumer failed: {:?}", e);
        }
        if let Err(e) = &secondary_result {
            warn!("Sending request to secondary consumer failed: {:?}", e);
        }

        // If either failed, return the error
        primary_result.and(secondary_result)
    }
}

impl<P, F> WriteRequestConsumer for RequestConsumerWithFallback<P, F>
where
    P: WriteRequestConsumer + Send + Sync,
    F: WriteRequestConsumer + Send + Sync,
{
    fn consume(&self, request: Arc<WriteRequest>) -> ConsumerResult<()> {
        if let Err(e) = self.primary.consume(Arc::clone(&request)) {
            warn!("Sending request to primary consumer failed. Attempting fallback.");
            // we want to notify the caller about the missing token error as it is a user error
            // todo: get rid of this once we figure out why the auth handle blocks in connect
            if let ConsumerError::MissingTokenError = e {
                return Err(ConsumerError::MissingTokenError);
            }
            return self.fallback.consume(request);
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct ListeningWriteRequestConsumer<C>
where
    C: WriteRequestConsumer,
{
    consumer: C,
    listeners: Vec<Arc<dyn NominalStreamListener>>,
}

impl<C> ListeningWriteRequestConsumer<C>
where
    C: WriteRequestConsumer,
{
    pub fn new(consumer: C, listeners: Vec<Arc<dyn NominalStreamListener>>) -> Self {
        Self {
            consumer,
            listeners,
        }
    }
}

impl<C> WriteRequestConsumer for ListeningWriteRequestConsumer<C>
where
    C: WriteRequestConsumer + Send + Sync,
{
    fn consume(&self, request: Arc<WriteRequest>) -> ConsumerResult<()> {
        match self.consumer.consume(Arc::clone(&request)) {
            Ok(_) => {
                self.listeners.on_success(&request);
                Ok(())
            }
            Err(e) => {
                self.listeners.on_error(&e, &request);
                Err(e)
            }
        }
    }

    fn manages_unflushed_points(&self) -> bool {
        self.consumer.manages_unflushed_points()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use apache_avro::Reader;
    use tempfile::NamedTempFile;

    use super::*;

    fn make_write_request(series: Vec<WriteSeries>) -> WriteRequest {
        WriteRequest { series }
    }

    fn make_series(name: &str, points: ColumnarPoints) -> WriteSeries {
        WriteSeries {
            channel: name.to_string(),
            tags: HashMap::new(),
            points,
        }
    }

    #[test]
    fn test_avro_file_with_all_value_types() {
        let tmp_file = NamedTempFile::new().unwrap();
        let path: std::path::PathBuf = tmp_file.path().to_path_buf();

        // Create consumer and write all types
        {
            let consumer = AvroFileConsumer::new_with_full_path(&path, true, None).unwrap();

            let double_series = make_series(
                "doubles",
                ColumnarPoints {
                    timestamps_ns: vec![1000_000_000_000, 1001_000_000_000],
                    values: ColumnarValues::Doubles(vec![1.5, 2.5]),
                },
            );

            let long_series = make_series(
                "longs",
                ColumnarPoints {
                    timestamps_ns: vec![1000_000_000_000, 1001_000_000_000],
                    values: ColumnarValues::Integers(vec![42, -100]),
                },
            );

            let string_series = make_series(
                "strings",
                ColumnarPoints {
                    timestamps_ns: vec![1000_000_000_000, 1001_000_000_000],
                    values: ColumnarValues::Strings(vec!["hello".to_string(), "world".to_string()]),
                },
            );

            let double_array_series = make_series(
                "double_arrays",
                ColumnarPoints {
                    timestamps_ns: vec![1000_000_000_000, 1001_000_000_000],
                    values: ColumnarValues::DoubleArrays(vec![
                        vec![1.0, 2.0, 3.0],
                        vec![4.0, 5.0],
                    ]),
                },
            );

            let string_array_series = make_series(
                "string_arrays",
                ColumnarPoints {
                    timestamps_ns: vec![1000_000_000_000, 1001_000_000_000],
                    values: ColumnarValues::StringArrays(vec![
                        vec!["a".to_string(), "b".to_string()],
                        vec!["c".to_string(), "d".to_string(), "e".to_string()],
                    ]),
                },
            );

            let struct_series = make_series(
                "structs",
                ColumnarPoints {
                    timestamps_ns: vec![1000_000_000_000, 1001_000_000_000],
                    values: ColumnarValues::Structs(vec![
                        r#"{"key": "value"}"#.to_string(),
                        r#"{"count": 42}"#.to_string(),
                    ]),
                },
            );

            let uint64_series = make_series(
                "uint64s",
                ColumnarPoints {
                    timestamps_ns: vec![1000_000_000_000, 1001_000_000_000],
                    values: ColumnarValues::Uint64s(vec![u64::MAX, 12345678901234567890]),
                },
            );

            let request = make_write_request(vec![
                double_series,
                long_series,
                string_series,
                double_array_series,
                string_array_series,
                struct_series,
                uint64_series,
            ]);

            consumer.consume(Arc::new(request)).unwrap();

            // Flush the writer by dropping it
            drop(consumer);
        }

        // Read back the file and verify
        let file = std::fs::File::open(&path).unwrap();
        let reader = Reader::new(file).unwrap();

        let records: Vec<_> = reader.map(|r| r.unwrap()).collect();
        assert_eq!(records.len(), 7, "Expected 7 series records");

        // Verify each record has the expected channel name and value types
        let channels: Vec<String> = records
            .iter()
            .filter_map(|r| {
                if let Value::Record(fields) = r {
                    fields.iter().find_map(|(name, value)| {
                        if name == "channel" {
                            if let Value::String(s) = value {
                                Some(s.clone())
                            } else {
                                None
                            }
                        } else {
                            None
                        }
                    })
                } else {
                    None
                }
            })
            .collect();

        assert!(channels.contains(&"doubles".to_string()));
        assert!(channels.contains(&"longs".to_string()));
        assert!(channels.contains(&"strings".to_string()));
        assert!(channels.contains(&"double_arrays".to_string()));
        assert!(channels.contains(&"string_arrays".to_string()));
        assert!(channels.contains(&"structs".to_string()));
        assert!(channels.contains(&"uint64s".to_string()));

        // Verify specific value types by checking the union discriminants
        for record in &records {
            if let Value::Record(fields) = record {
                let channel = fields.iter().find_map(|(name, value)| {
                    if name == "channel" {
                        if let Value::String(s) = value {
                            Some(s.clone())
                        } else {
                            None
                        }
                    } else {
                        None
                    }
                });

                let values = fields.iter().find_map(|(name, value)| {
                    if name == "values" { Some(value) } else { None }
                });

                if let (Some(channel), Some(Value::Array(values))) = (channel, values) {
                    assert_eq!(values.len(), 2, "Channel {} should have 2 values", channel);

                    match channel.as_str() {
                        "doubles" => {
                            assert_eq!(values[0], Value::Union(0, Box::new(Value::Double(1.5))));
                            assert_eq!(values[1], Value::Union(0, Box::new(Value::Double(2.5))));
                        }
                        "strings" => {
                            assert_eq!(
                                values[0],
                                Value::Union(1, Box::new(Value::String("hello".to_string())))
                            );
                            assert_eq!(
                                values[1],
                                Value::Union(1, Box::new(Value::String("world".to_string())))
                            );
                        }
                        "longs" => {
                            assert_eq!(values[0], Value::Union(2, Box::new(Value::Long(42))));
                            assert_eq!(values[1], Value::Union(2, Box::new(Value::Long(-100))));
                        }
                        "double_arrays" => {
                            assert_eq!(
                                values[0],
                                Value::Union(
                                    3,
                                    Box::new(Value::Record(vec![(
                                        "items".to_string(),
                                        Value::Array(vec![
                                            Value::Double(1.0),
                                            Value::Double(2.0),
                                            Value::Double(3.0)
                                        ])
                                    )]))
                                )
                            );
                            assert_eq!(
                                values[1],
                                Value::Union(
                                    3,
                                    Box::new(Value::Record(vec![(
                                        "items".to_string(),
                                        Value::Array(vec![Value::Double(4.0), Value::Double(5.0)])
                                    )]))
                                )
                            );
                        }
                        "string_arrays" => {
                            assert_eq!(
                                values[0],
                                Value::Union(
                                    4,
                                    Box::new(Value::Record(vec![(
                                        "items".to_string(),
                                        Value::Array(vec![
                                            Value::String("a".to_string()),
                                            Value::String("b".to_string())
                                        ])
                                    )]))
                                )
                            );
                            assert_eq!(
                                values[1],
                                Value::Union(
                                    4,
                                    Box::new(Value::Record(vec![(
                                        "items".to_string(),
                                        Value::Array(vec![
                                            Value::String("c".to_string()),
                                            Value::String("d".to_string()),
                                            Value::String("e".to_string())
                                        ])
                                    )]))
                                )
                            );
                        }
                        "structs" => {
                            assert_eq!(
                                values[0],
                                Value::Union(
                                    5,
                                    Box::new(Value::Record(vec![(
                                        "json".to_string(),
                                        Value::String(r#"{"key": "value"}"#.to_string())
                                    )]))
                                )
                            );
                            assert_eq!(
                                values[1],
                                Value::Union(
                                    5,
                                    Box::new(Value::Record(vec![(
                                        "json".to_string(),
                                        Value::String(r#"{"count": 42}"#.to_string())
                                    )]))
                                )
                            );
                        }
                        "uint64s" => {
                            // u64::MAX as i64 is -1, 12345678901234567890u64 as i64 is negative
                            assert_eq!(
                                values[0],
                                Value::Union(2, Box::new(Value::Long(u64::MAX as i64)))
                            );
                            assert_eq!(
                                values[1],
                                Value::Union(
                                    2,
                                    Box::new(Value::Long(12345678901234567890u64 as i64))
                                )
                            );
                        }
                        _ => panic!("Unexpected channel: {}", channel),
                    }
                }
            }
        }
    }

    #[test]
    fn reopening_path_with_overwrite_truncates_to_valid_avro_file() {
        let tmp_file = NamedTempFile::new().unwrap();
        let path: std::path::PathBuf = tmp_file.path().to_path_buf();

        write_integer_points(&path, 500);
        assert_eq!(read_integer_point_count(&path), 500);
        let first_size = std::fs::metadata(&path).unwrap().len();

        write_integer_points(&path, 5);
        assert_eq!(read_integer_point_count(&path), 5);
        let second_size = std::fs::metadata(&path).unwrap().len();

        assert!(
            second_size < first_size,
            "second write should shrink the file (first: {first_size} bytes, second: {second_size} bytes)"
        );
    }

    #[test]
    fn dropping_consumer_flushes_buffered_records() {
        let tmp_file = NamedTempFile::new().unwrap();
        let path: std::path::PathBuf = tmp_file.path().to_path_buf();

        {
            let consumer = AvroFileConsumer::new_with_full_path(&path, true, None).unwrap();

            let mut record = Record::new(&CORE_AVRO_SCHEMA).expect("Failed to create Avro record");
            record.put("channel", "ch".to_string());
            record.put("timestamps", Value::Array(vec![Value::Long(0)]));
            record.put(
                "values",
                Value::Array(vec![Value::Union(2, Box::new(Value::Long(42)))]),
            );
            record.put("tags", HashMap::<String, String>::new());

            consumer.writer.lock().append(record).unwrap();
        }

        assert_eq!(
            read_integer_point_count(&path),
            1,
            "expected the buffered point to land on disk after the consumer dropped"
        );
    }

    #[test]
    fn new_with_full_path_errors_when_overwrite_false_and_path_exists() {
        let tmp_file = NamedTempFile::new().unwrap();
        let path: std::path::PathBuf = tmp_file.path().to_path_buf();
        std::fs::write(&path, b"prior content").unwrap();

        let err = AvroFileConsumer::new_with_full_path(&path, false, None)
            .expect_err("expected AlreadyExists when overwrite=false and file exists");
        assert_eq!(err.kind(), std::io::ErrorKind::AlreadyExists);

        assert_eq!(std::fs::read(&path).unwrap(), b"prior content");
    }

    #[test]
    fn new_with_full_path_succeeds_when_overwrite_false_and_path_missing() {
        let tmp_dir = tempfile::tempdir().unwrap();
        let path = tmp_dir.path().join("fresh.avro");

        write_integer_points_with(&path, 3, false, None);
        assert_eq!(read_integer_point_count(&path), 3);
    }

    #[test]
    fn writes_dataset_rid_to_avro_user_metadata() {
        let tmp_file = NamedTempFile::new().unwrap();
        let path: std::path::PathBuf = tmp_file.path().to_path_buf();
        let rid = ResourceIdentifier::new("ri.catalog.main.dataset.abc123").unwrap();

        write_integer_points_with(&path, 1, true, Some(rid.clone()));

        let stored = read_dataset_rid_metadata(&path).expect("dataset_rid metadata missing");
        assert_eq!(stored, rid.to_string());
    }

    #[test]
    fn omits_dataset_rid_metadata_when_none() {
        let tmp_file = NamedTempFile::new().unwrap();
        let path: std::path::PathBuf = tmp_file.path().to_path_buf();

        write_integer_points_with(&path, 1, true, None);

        assert!(read_dataset_rid_metadata(&path).is_none());
    }

    fn write_integer_points(path: &std::path::PathBuf, count: i64) {
        write_integer_points_with(path, count, true, None);
    }

    fn write_integer_points_with(
        path: &std::path::PathBuf,
        count: i64,
        overwrite: bool,
        dataset_rid: Option<ResourceIdentifier>,
    ) {
        let consumer = AvroFileConsumer::new_with_full_path(path, overwrite, dataset_rid).unwrap();
        let series = WriteSeries {
            channel: "ch".to_string(),
            tags: HashMap::new(),
            points: ColumnarPoints {
                timestamps_ns: (0..count).map(|i| i * 1_000_000_000).collect(),
                values: ColumnarValues::Integers((0..count).collect()),
            },
        };
        consumer.append_series(&[series]).unwrap();
    }

    fn read_integer_point_count(path: &std::path::PathBuf) -> usize {
        let reader = Reader::new(std::fs::File::open(path).unwrap()).unwrap();
        let mut total = 0;
        for record in reader {
            let Value::Record(fields) = record.unwrap() else {
                panic!("expected Record");
            };
            let timestamps = fields
                .iter()
                .find(|(name, _)| name == "timestamps")
                .map(|(_, v)| v)
                .unwrap();
            if let Value::Array(arr) = timestamps {
                total += arr.len();
            }
        }
        total
    }

    fn read_dataset_rid_metadata(path: &std::path::PathBuf) -> Option<String> {
        let file = std::fs::File::open(path).unwrap();
        let reader = Reader::new(file).unwrap();
        reader
            .user_metadata()
            .get(DATASET_RID_METADATA_KEY)
            .map(|bytes| String::from_utf8(bytes.clone()).unwrap())
    }
}
