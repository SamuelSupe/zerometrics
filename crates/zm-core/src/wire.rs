//! Protobuf wire layouts used by Prometheus 3.17.0. Unknown fields are skipped.
//! Field numbers mirror prompb/{remote,types}.proto and io/prometheus/write/v2/types.proto.
use prost::{Message, Oneof};

macro_rules! proto_msg {
    ($($(#[$a:meta])* struct $n:ident { $($(#[$fa:meta])+ $f:ident: $t:ty),+ $(,)? })+) => {
        $($(#[$a])* #[derive(Clone, PartialEq, Message)] pub struct $n { $($(#[$fa])+ pub $f: $t),+ })+
    };
}

proto_msg! {
    struct WriteRequest { #[prost(message, repeated, tag = "1")] timeseries: Vec<TimeSeries>, #[prost(message, repeated, tag = "3")] metadata: Vec<MetricMetadata> }
    struct TimeSeries { #[prost(message, repeated, tag = "1")] labels: Vec<Label>, #[prost(message, repeated, tag = "2")] samples: Vec<Sample>, #[prost(message, repeated, tag = "3")] exemplars: Vec<Exemplar>, #[prost(message, repeated, tag = "4")] histograms: Vec<Histogram> }
    struct Label { #[prost(string, tag = "1")] name: String, #[prost(string, tag = "2")] value: String }
    struct Sample { #[prost(double, tag = "1")] value: f64, #[prost(int64, tag = "2")] timestamp: i64, #[prost(int64, tag = "3")] start_timestamp: i64 }
    struct MetricMetadata { #[prost(int32, tag = "1")] kind: i32, #[prost(string, tag = "2")] metric_family_name: String, #[prost(string, tag = "4")] help: String, #[prost(string, tag = "5")] unit: String }
    struct Exemplar { #[prost(message, repeated, tag = "1")] labels: Vec<Label>, #[prost(double, tag = "2")] value: f64, #[prost(int64, tag = "3")] timestamp: i64 }
    struct ExemplarV2 { #[prost(uint32, repeated, tag = "1")] labels_refs: Vec<u32>, #[prost(double, tag = "2")] value: f64, #[prost(int64, tag = "3")] timestamp: i64 }
    struct WriteRequestV2 { #[prost(string, repeated, tag = "4")] symbols: Vec<String>, #[prost(message, repeated, tag = "5")] timeseries: Vec<TimeSeriesV2> }
    struct TimeSeriesV2 { #[prost(uint32, repeated, tag = "1")] labels_refs: Vec<u32>, #[prost(message, repeated, tag = "2")] samples: Vec<Sample>, #[prost(message, repeated, tag = "3")] histograms: Vec<Histogram>, #[prost(message, repeated, tag = "4")] exemplars: Vec<ExemplarV2>, #[prost(message, optional, tag = "5")] metadata: Option<MetadataV2> }
    struct MetadataV2 { #[prost(int32, tag = "1")] kind: i32, #[prost(uint32, tag = "3")] help_ref: u32, #[prost(uint32, tag = "4")] unit_ref: u32 }
    #[derive(Copy)] struct Span { #[prost(sint32, tag = "1")] offset: i32, #[prost(uint32, tag = "2")] length: u32 }
    struct Histogram {
        #[prost(oneof = "Count", tags = "1,2")] count: Option<Count>,
        #[prost(double, tag = "3")] sum: f64,
        #[prost(sint32, tag = "4")] schema: i32,
        #[prost(double, tag = "5")] zero_threshold: f64,
        #[prost(oneof = "ZeroCount", tags = "6,7")] zero_count: Option<ZeroCount>,
        #[prost(message, repeated, tag = "8")] negative_spans: Vec<Span>,
        #[prost(sint64, repeated, tag = "9")] negative_deltas: Vec<i64>,
        #[prost(double, repeated, tag = "10")] negative_counts: Vec<f64>,
        #[prost(message, repeated, tag = "11")] positive_spans: Vec<Span>,
        #[prost(sint64, repeated, tag = "12")] positive_deltas: Vec<i64>,
        #[prost(double, repeated, tag = "13")] positive_counts: Vec<f64>,
        #[prost(int32, tag = "14")] reset_hint: i32,
        #[prost(int64, tag = "15")] timestamp: i64,
        #[prost(double, repeated, tag = "16")] custom_values: Vec<f64>,
        #[prost(int64, tag = "17")] start_timestamp: i64,
    }
}

#[derive(Clone, Copy, PartialEq, Oneof)]
pub enum Count {
    #[prost(uint64, tag = "1")]
    Int(u64),
    #[prost(double, tag = "2")]
    Float(f64),
}
#[derive(Clone, Copy, PartialEq, Oneof)]
pub enum ZeroCount {
    #[prost(uint64, tag = "6")]
    Int(u64),
    #[prost(double, tag = "7")]
    Float(f64),
}
