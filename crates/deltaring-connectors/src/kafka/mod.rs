//! Production Pure Safe-Rust Apache Kafka Source, Sink, Wire Protocol & Partition Ingestor
//! (`deltaring-connectors::kafka`, ZERO `rdkafka` / C crypto / TLS / `tokio`).

pub mod batch_source;
pub mod cluster;
mod cluster_txn;
pub(crate) mod factory_wiring;
mod fetch_multi;
pub mod ingestor;
pub mod record_batch;
pub mod sink;
mod sink_codec;
pub mod source;
pub(crate) mod sr_wiring;
mod wire_codec;
pub mod wire_proto;
pub mod wire_txn;

pub use cluster::{KafkaClusterClient, KafkaClusterConfig};
pub use ingestor::{
    kafka_record_schema, KafkaPartitionCursor, KafkaPartitionIngestor, KafkaPortConfig,
    KafkaPortError, KafkaRecord,
};
pub use record_batch::{
    decode_record_batches_v2, encode_record_batch_v2, AbortedTxnRange, DecodedFetchPayload,
    KafkaCompression, ProduceItem, RecordBatchEncodeMeta,
};
pub use sink::{KafkaSinkRuntimeConfig, KafkaTransactionalSink};
pub use source::{KafkaBatchSource, KafkaMultiplexedCdcStream, KafkaSourceRuntimeConfig};
pub use wire_proto::{
    BrokerNode, ClusterMetadata, KafkaBrokerConn, PartitionFetchResponse, PartitionMeta,
    SaslAuthConfig, TopicMeta,
};
pub use wire_txn::{is_retriable_kafka_error, PartitionProduceResult};
