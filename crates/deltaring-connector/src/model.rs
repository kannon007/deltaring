//! Canonical Engine IR, Logical Types, Capabilities, and Changelog Batches (`deltaring-connector::model`).
//!
//! Zero concrete database wire protocols; defines the `N + M` neutral contract between
//! all `Source` and `Sink` thin plugins.

use std::collections::{BTreeMap, HashMap};
use std::fmt;

use arrow_buffer::ScalarBuffer;
use arrow_schema::{ArrowError, Field, SchemaRef};
use deltaring_core::{CoreError, DeltaBatch};
use serde::{Deserialize, Serialize};

pub use crate::cursor::{
    ConnectorCheckpointState, InFlightEpochFence, OpaqueCursor, PendingSinkCommit,
    SchemaVersionEntry, SplitCursor, SplitDesc, SyncPhase, TableSyncProgress,
};

/// Arrow [`Field::metadata`] key carrying the neutral engine [`LogicalType`].
pub const LOGICAL_TYPE_META_KEY: &str = "deltaring:logical_type";

/// Neutral logical type annotation eliminating `N x M` source-to-sink dialect coupling.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum LogicalType {
    Varchar(u32),
    Char(u32),
    UInt64,
    DecimalVar,
    Uuid,
    Json,
    Bson,
    Variant,
    TimeTz,
    TimestampLtz,
    Inet,
    Geometry,
    Xml,
}

impl LogicalType {
    pub fn to_meta_value(&self) -> String {
        match self {
            Self::Varchar(n) => format!("varchar({n})"),
            Self::Char(n) => format!("char({n})"),
            Self::UInt64 => "uint64".into(),
            Self::DecimalVar => "decimal_var".into(),
            Self::Uuid => "uuid".into(),
            Self::Json => "json".into(),
            Self::Bson => "bson".into(),
            Self::Variant => "variant".into(),
            Self::TimeTz => "time_tz".into(),
            Self::TimestampLtz => "timestamp_ltz".into(),
            Self::Inet => "inet".into(),
            Self::Geometry => "geometry".into(),
            Self::Xml => "xml".into(),
        }
    }

    pub fn from_meta_value(raw: &str) -> Option<Self> {
        let s = raw.trim();
        if let Some(inner) = s.strip_prefix("varchar(").and_then(|r| r.strip_suffix(')')) {
            return inner.parse::<u32>().ok().map(Self::Varchar);
        }
        if let Some(inner) = s.strip_prefix("char(").and_then(|r| r.strip_suffix(')')) {
            return inner.parse::<u32>().ok().map(Self::Char);
        }
        match s {
            "uint64" => Some(Self::UInt64),
            "decimal_var" => Some(Self::DecimalVar),
            "uuid" => Some(Self::Uuid),
            "json" => Some(Self::Json),
            "bson" => Some(Self::Bson),
            "variant" => Some(Self::Variant),
            "time_tz" => Some(Self::TimeTz),
            "timestamp_ltz" => Some(Self::TimestampLtz),
            "inet" => Some(Self::Inet),
            "geometry" => Some(Self::Geometry),
            "xml" => Some(Self::Xml),
            _ => None,
        }
    }
}

/// Attaches a [`LogicalType`] annotation to an Arrow [`Field`] while preserving existing metadata.
pub fn with_logical_type(mut field: Field, lt: LogicalType) -> Field {
    let mut meta: HashMap<String, String> = field.metadata().clone().into();
    meta.insert(LOGICAL_TYPE_META_KEY.to_string(), lt.to_meta_value());
    field.set_metadata(meta);
    field
}

/// Extracts a [`LogicalType`] annotation from an Arrow [`Field`], if present and valid.
pub fn extract_logical_type(field: &Field) -> Option<LogicalType> {
    field.metadata().get(LOGICAL_TYPE_META_KEY).and_then(|v| LogicalType::from_meta_value(v))
}

/// Three-part canonical table identifier `(catalog, namespace, name)`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct TableId {
    pub catalog: Option<String>,
    pub namespace: String,
    pub name: String,
}

impl TableId {
    pub fn new(namespace: impl Into<String>, name: impl Into<String>) -> Self {
        Self { catalog: None, namespace: namespace.into(), name: name.into() }
    }

    pub fn with_catalog(
        catalog: impl Into<String>,
        namespace: impl Into<String>,
        name: impl Into<String>,
    ) -> Self {
        Self { catalog: Some(catalog.into()), namespace: namespace.into(), name: name.into() }
    }

    pub fn qualified_name(&self) -> String {
        match &self.catalog {
            Some(c) => format!("{c}.{}.{}", self.namespace, self.name),
            None => format!("{}.{}", self.namespace, self.name),
        }
    }

    /// Collision-free length-prefixed checkpoint key immune to embedded `.` in identifiers.
    pub fn canonical_key(&self) -> String {
        match &self.catalog {
            Some(c) => format!(
                "c{}:{c}|n{}:{}|t{}:{}",
                c.len(),
                self.namespace.len(),
                self.namespace,
                self.name.len(),
                self.name
            ),
            None => format!(
                "c-|n{}:{}|t{}:{}",
                self.namespace.len(),
                self.namespace,
                self.name.len(),
                self.name
            ),
        }
    }
}

impl fmt::Display for TableId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.qualified_name())
    }
}

/// Neutral table specification shared by `SourceMetadata` and `SinkSchemaAdmin`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableSpec {
    pub id: TableId,
    pub schema: SchemaRef,
    pub pk_columns: Vec<String>,
    pub partition_columns: Vec<String>,
    pub properties: BTreeMap<String, String>,
}

impl TableSpec {
    pub fn new(id: TableId, schema: SchemaRef, pk_columns: Vec<String>) -> Self {
        Self {
            id,
            schema,
            pk_columns,
            partition_columns: Vec::new(),
            properties: BTreeMap::new(),
        }
    }
}

/// 2-bit row-level CDC mutation kind (`+I=0, -U=1, +U=2, -D=3`).
#[repr(u8)]
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum RowKind {
    Insert = 0,
    UpdateBefore = 1,
    UpdateAfter = 2,
    Delete = 3,
}

/// Ordered vectorized changelog batch preserving zero-copy [`DeltaBatch`] plus optional CDC row kinds
/// and partial-update column masks.
#[derive(Clone, Debug)]
pub struct ChangelogBatch {
    pub batch: DeltaBatch,
    pub row_kinds: Option<ScalarBuffer<u8>>,
    pub changed_cols_mask: Option<Vec<bool>>,
}

impl ChangelogBatch {
    pub fn from_deltaring(batch: DeltaBatch) -> Self {
        Self { batch, row_kinds: None, changed_cols_mask: None }
    }

    pub fn with_row_kinds(mut self, kinds: ScalarBuffer<u8>) -> Self {
        self.row_kinds = Some(kinds);
        self
    }

    pub fn with_changed_cols(mut self, mask: Vec<bool>) -> Self {
        self.changed_cols_mask = Some(mask);
        self
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CommitGuarantee {
    TwoPhase,
    AtomicCas,
    IdempotentReplay,
    AtLeastOnce,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct SourceCapabilities {
    pub supports_cdc: bool,
    pub supports_exported_snapshot: bool,
    pub emits_full_before_image: bool,
    pub emits_unchanged_large_cols: bool,
}

impl Default for SourceCapabilities {
    fn default() -> Self {
        Self {
            supports_cdc: false,
            supports_exported_snapshot: false,
            emits_full_before_image: false,
            emits_unchanged_large_cols: true,
        }
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct SinkCapabilities {
    pub commit_guarantee: CommitGuarantee,
    pub accepts_ordered_op_stream: bool,
    pub supports_upsert: bool,
    pub supports_delete_by_key: bool,
    pub supports_exact_keyless_delete: bool,
    pub supports_partial_column_update: bool,
    pub supports_partition_overwrite: bool,
    pub supports_online_ddl: bool,
    pub case_sensitive_identifiers: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WriteMode {
    Append,
    Upsert,
    OverwriteTable,
    OverwritePartition(String),
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReadMode {
    FullSnapshot,
    IncrementalBatch,
    SnapshotThenCdc,
    CdcOnly,
}

/// Generates the deterministic 2PC transaction label `deltaring_p{pipeline_id}_t{table_ord}_e{epoch_id}`.
#[inline]
pub fn deterministic_txn_label(pipeline_id: u32, table_ord: u32, epoch_id: u64) -> String {
    format!("deltaring_p{pipeline_id}_t{table_ord}_e{epoch_id}")
}

/// Generates a deterministic retry-aware transaction label strictly bounded to `<= 64` ASCII bytes
/// (MySQL XA / StarRocks label limit). `attempt == 0` is bit-identical to [`deterministic_txn_label`];
/// larger attempts use `_r{attempt}` if `<= 64B`, else an injective compact hex form `dr_...` (`<= 47B`).
#[inline]
pub fn deterministic_txn_label_attempt(
    pipeline_id: u32,
    table_ord: u32,
    epoch_id: u64,
    attempt: u32,
) -> String {
    if attempt == 0 {
        return deterministic_txn_label(pipeline_id, table_ord, epoch_id);
    }
    let full = format!("deltaring_p{pipeline_id}_t{table_ord}_e{epoch_id}_r{attempt}");
    if full.len() <= 64 {
        full
    } else {
        format!("dr_{pipeline_id:x}_{table_ord:x}_{epoch_id:x}_r{attempt:x}")
    }
}

#[derive(Debug)]
pub enum ConnectorError {
    InvalidInput(String),
    PreflightRejected(String),
    Protocol(String),
    Transport(String),
    Io(std::io::Error),
    Core(CoreError),
    Arrow(ArrowError),
}

impl fmt::Display for ConnectorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidInput(m) => write!(f, "invalid connector input: {m}"),
            Self::PreflightRejected(m) => write!(f, "pipeline preflight rejected: {m}"),
            Self::Protocol(m) => write!(f, "connector protocol error: {m}"),
            Self::Transport(m) => write!(f, "connector transport error: {m}"),
            Self::Io(e) => write!(f, "connector I/O error: {e}"),
            Self::Core(e) => write!(f, "connector core error: {e}"),
            Self::Arrow(e) => write!(f, "connector Arrow error: {e}"),
        }
    }
}

impl std::error::Error for ConnectorError {}
impl From<std::io::Error> for ConnectorError {
    fn from(e: std::io::Error) -> Self { Self::Io(e) }
}
impl From<CoreError> for ConnectorError {
    fn from(e: CoreError) -> Self { Self::Core(e) }
}
impl From<ArrowError> for ConnectorError {
    fn from(e: ArrowError) -> Self { Self::Arrow(e) }
}
