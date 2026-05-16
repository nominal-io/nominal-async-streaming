use std::collections::BTreeMap;
use std::collections::HashMap;
use std::time::Duration;

use conjure_object::BearerToken;
use nominal_api::objects::api::rids::WorkspaceRid;
use nominal_api::tonic::google::protobuf::Timestamp;
use nominal_api::tonic::io::nominal::scout::api::proto::DoubleArrayPoint;
use nominal_api::tonic::io::nominal::scout::api::proto::DoublePoint;
use nominal_api::tonic::io::nominal::scout::api::proto::IntegerPoint;
use nominal_api::tonic::io::nominal::scout::api::proto::StringArrayPoint;
use nominal_api::tonic::io::nominal::scout::api::proto::StringPoint;
use nominal_api::tonic::io::nominal::scout::api::proto::StructPoint;
use nominal_api::tonic::io::nominal::scout::api::proto::Uint64Point;

const NANOS_PER_SECOND: i64 = 1_000_000_000;

/// A descriptor for a channel.
///
/// Note that this is used internally to compare channels.
#[derive(Clone, Debug, Eq, Hash, PartialEq, Ord, PartialOrd)]
pub struct ChannelDescriptor {
    /// The name of the channel.
    pub name: String,
    /// The tags associated with the channel, if any.
    pub tags: Option<BTreeMap<String, String>>,
}

impl ChannelDescriptor {
    /// Creates a new channel descriptor from the given `name`.
    ///
    /// If you would like to include tags, see also [`Self::with_tags`].
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            tags: None,
        }
    }

    /// Creates a new channel descriptor from the given `name` and `tags`.
    pub fn with_tags(
        name: impl Into<String>,
        tags: impl IntoIterator<Item = (impl Into<String>, impl Into<String>)>,
    ) -> Self {
        Self {
            name: name.into(),
            tags: Some(
                tags.into_iter()
                    .map(|(key, value)| (key.into(), value.into()))
                    .collect(),
            ),
        }
    }
}

pub trait AuthProvider: Clone + Send + Sync {
    fn token(&self) -> Option<BearerToken>;

    fn workspace_rid(&self) -> Option<WorkspaceRid> {
        None
    }
}

/// Columnar representation of values for a series of data points.
#[derive(Clone, Debug)]
pub enum ColumnarValues {
    Doubles(Vec<f64>),
    Strings(Vec<String>),
    Integers(Vec<i64>),
    Uint64s(Vec<u64>),
    Structs(Vec<String>),           // JSON strings
    DoubleArrays(Vec<Vec<f64>>),
    StringArrays(Vec<Vec<String>>),
}

/// Columnar representation of a series of data points.
#[derive(Clone, Debug)]
pub struct ColumnarPoints {
    pub timestamps_ns: Vec<i64>,
    pub values: ColumnarValues,
}

/// Internal write request type (columnar).
#[derive(Debug)]
pub struct WriteRequest {
    pub series: Vec<WriteSeries>,
}

/// Internal per-series type (columnar).
#[derive(Debug)]
pub struct WriteSeries {
    pub channel: String,
    pub tags: HashMap<String, String>,
    pub points: ColumnarPoints,
}

pub trait IntoPoints {
    fn into_columnar(self) -> ColumnarPoints;
}

impl IntoPoints for ColumnarPoints {
    fn into_columnar(self) -> ColumnarPoints {
        self
    }
}

// ── Tuple APIs (zero-copy primary path) ─────────────────────────────────────

impl IntoPoints for (Vec<i64>, Vec<f64>) {
    fn into_columnar(self) -> ColumnarPoints {
        ColumnarPoints {
            timestamps_ns: self.0,
            values: ColumnarValues::Doubles(self.1),
        }
    }
}

impl IntoPoints for (Vec<i64>, Vec<String>) {
    fn into_columnar(self) -> ColumnarPoints {
        ColumnarPoints {
            timestamps_ns: self.0,
            values: ColumnarValues::Strings(self.1),
        }
    }
}

impl IntoPoints for (Vec<i64>, Vec<i64>) {
    fn into_columnar(self) -> ColumnarPoints {
        ColumnarPoints {
            timestamps_ns: self.0,
            values: ColumnarValues::Integers(self.1),
        }
    }
}

impl IntoPoints for (Vec<i64>, Vec<u64>) {
    fn into_columnar(self) -> ColumnarPoints {
        ColumnarPoints {
            timestamps_ns: self.0,
            values: ColumnarValues::Uint64s(self.1),
        }
    }
}

// ── Row-major compat APIs ─────────────────────────────────────────────────────

impl IntoPoints for Vec<DoublePoint> {
    fn into_columnar(self) -> ColumnarPoints {
        let mut ts = Vec::with_capacity(self.len());
        let mut vs = Vec::with_capacity(self.len());
        for p in self {
            let t = p.timestamp.unwrap_or_default();
            ts.push(t.seconds * NANOS_PER_SECOND + t.nanos as i64);
            vs.push(p.value);
        }
        ColumnarPoints {
            timestamps_ns: ts,
            values: ColumnarValues::Doubles(vs),
        }
    }
}

impl IntoPoints for Vec<StringPoint> {
    fn into_columnar(self) -> ColumnarPoints {
        let mut ts = Vec::with_capacity(self.len());
        let mut vs = Vec::with_capacity(self.len());
        for p in self {
            let t = p.timestamp.unwrap_or_default();
            ts.push(t.seconds * NANOS_PER_SECOND + t.nanos as i64);
            vs.push(p.value);
        }
        ColumnarPoints {
            timestamps_ns: ts,
            values: ColumnarValues::Strings(vs),
        }
    }
}

impl IntoPoints for Vec<IntegerPoint> {
    fn into_columnar(self) -> ColumnarPoints {
        let mut ts = Vec::with_capacity(self.len());
        let mut vs = Vec::with_capacity(self.len());
        for p in self {
            let t = p.timestamp.unwrap_or_default();
            ts.push(t.seconds * NANOS_PER_SECOND + t.nanos as i64);
            vs.push(p.value);
        }
        ColumnarPoints {
            timestamps_ns: ts,
            values: ColumnarValues::Integers(vs),
        }
    }
}

impl IntoPoints for Vec<Uint64Point> {
    fn into_columnar(self) -> ColumnarPoints {
        let mut ts = Vec::with_capacity(self.len());
        let mut vs = Vec::with_capacity(self.len());
        for p in self {
            let t = p.timestamp.unwrap_or_default();
            ts.push(t.seconds * NANOS_PER_SECOND + t.nanos as i64);
            vs.push(p.value);
        }
        ColumnarPoints {
            timestamps_ns: ts,
            values: ColumnarValues::Uint64s(vs),
        }
    }
}

impl IntoPoints for Vec<StructPoint> {
    fn into_columnar(self) -> ColumnarPoints {
        let mut ts = Vec::with_capacity(self.len());
        let mut vs = Vec::with_capacity(self.len());
        for p in self {
            let t = p.timestamp.unwrap_or_default();
            ts.push(t.seconds * NANOS_PER_SECOND + t.nanos as i64);
            vs.push(p.json_string);
        }
        ColumnarPoints {
            timestamps_ns: ts,
            values: ColumnarValues::Structs(vs),
        }
    }
}

impl IntoPoints for Vec<DoubleArrayPoint> {
    fn into_columnar(self) -> ColumnarPoints {
        let mut ts = Vec::with_capacity(self.len());
        let mut vs = Vec::with_capacity(self.len());
        for p in self {
            let t = p.timestamp.unwrap_or_default();
            ts.push(t.seconds * NANOS_PER_SECOND + t.nanos as i64);
            vs.push(p.value);
        }
        ColumnarPoints {
            timestamps_ns: ts,
            values: ColumnarValues::DoubleArrays(vs),
        }
    }
}

impl IntoPoints for Vec<StringArrayPoint> {
    fn into_columnar(self) -> ColumnarPoints {
        let mut ts = Vec::with_capacity(self.len());
        let mut vs = Vec::with_capacity(self.len());
        for p in self {
            let t = p.timestamp.unwrap_or_default();
            ts.push(t.seconds * NANOS_PER_SECOND + t.nanos as i64);
            vs.push(p.value);
        }
        ColumnarPoints {
            timestamps_ns: ts,
            values: ColumnarValues::StringArrays(vs),
        }
    }
}

pub trait IntoTimestamp {
    fn into_timestamp(self) -> Timestamp;
}

impl IntoTimestamp for Duration {
    fn into_timestamp(self) -> Timestamp {
        Timestamp {
            seconds: self.as_secs() as i64,
            nanos: self.subsec_nanos() as i32,
        }
    }
}

impl<T: chrono::TimeZone> IntoTimestamp for chrono::DateTime<T> {
    fn into_timestamp(self) -> Timestamp {
        Timestamp {
            seconds: self.timestamp(),
            nanos: self.timestamp_subsec_nanos() as i32,
        }
    }
}

impl IntoTimestamp for i64 {
    fn into_timestamp(self) -> Timestamp {
        Timestamp {
            seconds: (self / NANOS_PER_SECOND),
            nanos: (self % NANOS_PER_SECOND) as i32,
        }
    }
}
