//! Wire Control Envelopes for Out-of-Process [`super::sidecar_bridge::IpcSidecarBridge`].
//!
//! Lightweight JSON control headers travel inside `SidecarFrame::Control`, while tabular payloads
//! stream zero-copy through `SidecarFrame::Batch` (`arrow-ipc 60.2` + `64B FrameEnvelope`).

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, TimeUnit};
use serde::{Deserialize, Serialize};

use crate::model::{ConnectorError, OpaqueCursor, TableId, TableSpec, WriteMode};
use crate::schema_planner::{ColumnEvolution, TableSchemaPlan};

#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SidecarTimeUnitWire {
    Second,
    Millisecond,
    Microsecond,
    Nanosecond,
}

impl SidecarTimeUnitWire {
    fn from_arrow(u: &TimeUnit) -> Self {
        match u {
            TimeUnit::Second => Self::Second,
            TimeUnit::Millisecond => Self::Millisecond,
            TimeUnit::Microsecond => Self::Microsecond,
            TimeUnit::Nanosecond => Self::Nanosecond,
        }
    }
    fn to_arrow(self) -> TimeUnit {
        match self {
            Self::Second => TimeUnit::Second,
            Self::Millisecond => TimeUnit::Millisecond,
            Self::Microsecond => TimeUnit::Microsecond,
            Self::Nanosecond => TimeUnit::Nanosecond,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SidecarDataTypeWire {
    Boolean,
    Int8,
    Int16,
    Int32,
    Int64,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    Float32,
    Float64,
    Decimal128 { p: u8, s: i8 },
    Date32,
    Date64,
    Time32(SidecarTimeUnitWire),
    Time64(SidecarTimeUnitWire),
    Timestamp { unit: SidecarTimeUnitWire, tz: Option<String> },
    BinaryView,
    FixedSizeBinary(i32),
    Utf8View,
}

impl SidecarDataTypeWire {
    pub fn from_arrow(dt: &DataType) -> Result<Self, ConnectorError> {
        Ok(match dt {
            DataType::Boolean => Self::Boolean,
            DataType::Int8 => Self::Int8,
            DataType::Int16 => Self::Int16,
            DataType::Int32 => Self::Int32,
            DataType::Int64 => Self::Int64,
            DataType::UInt8 => Self::UInt8,
            DataType::UInt16 => Self::UInt16,
            DataType::UInt32 => Self::UInt32,
            DataType::UInt64 => Self::UInt64,
            DataType::Float32 => Self::Float32,
            DataType::Float64 => Self::Float64,
            DataType::Decimal128(p, s) => Self::Decimal128 { p: *p, s: *s },
            DataType::Date32 => Self::Date32,
            DataType::Date64 => Self::Date64,
            DataType::Time32(u) => Self::Time32(SidecarTimeUnitWire::from_arrow(u)),
            DataType::Time64(u) => Self::Time64(SidecarTimeUnitWire::from_arrow(u)),
            DataType::Timestamp(u, tz) => Self::Timestamp {
                unit: SidecarTimeUnitWire::from_arrow(u),
                tz: tz.as_ref().map(|s| s.to_string()),
            },
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView => Self::BinaryView,
            DataType::FixedSizeBinary(n) => Self::FixedSizeBinary(*n),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Self::Utf8View,
            other => return Err(ConnectorError::InvalidInput(format!("unsupported sidecar DataType {other:?}"))),
        })
    }

    pub fn to_arrow(&self) -> DataType {
        match self {
            Self::Boolean => DataType::Boolean,
            Self::Int8 => DataType::Int8,
            Self::Int16 => DataType::Int16,
            Self::Int32 => DataType::Int32,
            Self::Int64 => DataType::Int64,
            Self::UInt8 => DataType::UInt8,
            Self::UInt16 => DataType::UInt16,
            Self::UInt32 => DataType::UInt32,
            Self::UInt64 => DataType::UInt64,
            Self::Float32 => DataType::Float32,
            Self::Float64 => DataType::Float64,
            Self::Decimal128 { p, s } => DataType::Decimal128(*p, *s),
            Self::Date32 => DataType::Date32,
            Self::Date64 => DataType::Date64,
            Self::Time32(u) => DataType::Time32(u.to_arrow()),
            Self::Time64(u) => DataType::Time64(u.to_arrow()),
            Self::Timestamp { unit, tz } => DataType::Timestamp(unit.to_arrow(), tz.as_deref().map(Arc::from)),
            Self::BinaryView => DataType::BinaryView,
            Self::FixedSizeBinary(n) => DataType::FixedSizeBinary(*n),
            Self::Utf8View => DataType::Utf8View,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SidecarFieldWire {
    pub name: String,
    pub data_type: SidecarDataTypeWire,
    pub nullable: bool,
    pub metadata: BTreeMap<String, String>,
}

impl SidecarFieldWire {
    pub fn from_arrow(f: &Field) -> Result<Self, ConnectorError> {
        Ok(Self {
            name: f.name().clone(),
            data_type: SidecarDataTypeWire::from_arrow(f.data_type())?,
            nullable: f.is_nullable(),
            metadata: f.metadata().iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
        })
    }

    pub fn to_arrow(&self) -> Field {
        let meta: HashMap<String, String> = self.metadata.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        Field::new(&self.name, self.data_type.to_arrow(), self.nullable).with_metadata(meta)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SidecarTableSpecWire {
    pub id: TableId,
    pub fields: Vec<SidecarFieldWire>,
    pub pk_columns: Vec<String>,
    pub partition_columns: Vec<String>,
    pub properties: BTreeMap<String, String>,
}

impl SidecarTableSpecWire {
    pub fn from_spec(spec: &TableSpec) -> Result<Self, ConnectorError> {
        let fields = spec
            .schema
            .fields()
            .iter()
            .map(|f| SidecarFieldWire::from_arrow(f.as_ref()))
            .collect::<Result<_, _>>()?;
        Ok(Self {
            id: spec.id.clone(),
            fields,
            pk_columns: spec.pk_columns.clone(),
            partition_columns: spec.partition_columns.clone(),
            properties: spec.properties.clone(),
        })
    }

    pub fn to_spec(&self) -> TableSpec {
        let fields: Vec<Field> = self.fields.iter().map(SidecarFieldWire::to_arrow).collect();
        let mut spec = TableSpec::new(self.id.clone(), Arc::new(Schema::new(fields)), self.pk_columns.clone());
        spec.partition_columns.clone_from(&self.partition_columns);
        spec.properties.clone_from(&self.properties);
        spec
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SidecarEvolutionWire {
    AddColumn(SidecarFieldWire),
    WidenType { name: String, from: SidecarDataTypeWire, to: SidecarDataTypeWire },
    WidenLength { name: String, from: u32, to: u32 },
    RenameColumn { from: String, to: String },
    RelaxNullable { name: String },
    DropColumn { name: String },
}

impl SidecarEvolutionWire {
    pub fn from_plan(plan: &TableSchemaPlan) -> Result<SidecarPlanWire, ConnectorError> {
        match plan {
            TableSchemaPlan::NoOp => Ok(SidecarPlanWire::NoOp),
            TableSchemaPlan::CreateTable { schema, pk_columns } => {
                let fields = schema.fields().iter().map(|f| SidecarFieldWire::from_arrow(f)).collect::<Result<_, _>>()?;
                Ok(SidecarPlanWire::CreateTable { fields, pk_columns: pk_columns.clone() })
            }
            TableSchemaPlan::Evolve(acts) => {
                let mut out = Vec::with_capacity(acts.len());
                for a in acts {
                    out.push(match a {
                        ColumnEvolution::AddColumn { field } => Self::AddColumn(SidecarFieldWire::from_arrow(field)?),
                        ColumnEvolution::WidenType { name, from, to } => Self::WidenType {
                            name: name.clone(),
                            from: SidecarDataTypeWire::from_arrow(from)?,
                            to: SidecarDataTypeWire::from_arrow(to)?,
                        },
                        ColumnEvolution::WidenLength { name, from, to } => Self::WidenLength { name: name.clone(), from: *from, to: *to },
                        ColumnEvolution::RenameColumn { from, to } => Self::RenameColumn { from: from.clone(), to: to.clone() },
                        ColumnEvolution::RelaxNullable { name } => Self::RelaxNullable { name: name.clone() },
                        ColumnEvolution::DropColumn { name } => Self::DropColumn { name: name.clone() },
                    });
                }
                Ok(SidecarPlanWire::Evolve(out))
            }
        }
    }

    pub fn to_evolution(&self) -> ColumnEvolution {
        match self {
            Self::AddColumn(f) => ColumnEvolution::AddColumn { field: f.to_arrow() },
            Self::WidenType { name, from, to } => ColumnEvolution::WidenType {
                name: name.clone(),
                from: from.to_arrow(),
                to: to.to_arrow(),
            },
            Self::WidenLength { name, from, to } => ColumnEvolution::WidenLength { name: name.clone(), from: *from, to: *to },
            Self::RenameColumn { from, to } => ColumnEvolution::RenameColumn { from: from.clone(), to: to.clone() },
            Self::RelaxNullable { name } => ColumnEvolution::RelaxNullable { name: name.clone() },
            Self::DropColumn { name } => ColumnEvolution::DropColumn { name: name.clone() },
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SidecarPlanWire {
    NoOp,
    CreateTable { fields: Vec<SidecarFieldWire>, pk_columns: Vec<String> },
    Evolve(Vec<SidecarEvolutionWire>),
}

impl SidecarPlanWire {
    pub fn to_plan(&self) -> TableSchemaPlan {
        match self {
            Self::NoOp => TableSchemaPlan::NoOp,
            Self::CreateTable { fields, pk_columns } => {
                let fs: Vec<Field> = fields.iter().map(SidecarFieldWire::to_arrow).collect();
                TableSchemaPlan::CreateTable { schema: Arc::new(Schema::new(fs)), pk_columns: pk_columns.clone() }
            }
            Self::Evolve(acts) => TableSchemaPlan::Evolve(acts.iter().map(SidecarEvolutionWire::to_evolution).collect()),
        }
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SidecarWriteKind {
    OrderedChangelog,
    Upsert,
    DeleteByKey,
    DeleteExactRows,
    Append,
    OverwritePartition,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SidecarCdcWire {
    None,
    Begin { xid: u64, cursor: OpaqueCursor, ts_ms: i64 },
    Data {
        xid: Option<u64>,
        table: TableId,
        cursor: OpaqueCursor,
        row_kinds: Option<Vec<u8>>,
        changed_cols_mask: Option<Vec<bool>>,
    },
    Commit { xid: u64, cursor: OpaqueCursor, ts_ms: i64 },
    Abort { xid: u64, cursor: Option<OpaqueCursor> },
    Truncate { xid: Option<u64>, tables: Vec<TableId>, cursor: OpaqueCursor },
    SchemaChanged {
        #[serde(default)]
        xid: Option<u64>,
        table: TableId,
        spec: SidecarTableSpecWire,
        cursor: OpaqueCursor,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SidecarControlReq {
    ListTables { catalog: Option<String>, namespaces: Option<Vec<String>> },
    TableSpec { table: TableId },
    NextSplit { table: TableId, cursor: Option<Vec<u8>>, target_rows: usize },
    ReadSplit { table: TableId, split_id: u64, payload: Vec<u8> },
    FenceCursor,
    NextCdcEvent { after_cursor: Option<OpaqueCursor> },
    AckCursor { cursor: OpaqueCursor },
    InspectTable { table: TableId },
    ApplyPlan { table: TableId, plan: SidecarPlanWire },
    BeginEpoch { table: TableId, txn_label: String, epoch_id: u64, mode: WriteMode },
    WriteOp {
        table: TableId,
        kind: SidecarWriteKind,
        row_kinds: Option<Vec<u8>>,
        changed_cols_mask: Option<Vec<bool>>,
        partition: Option<String>,
    },
    PrepareEpoch { table: TableId, txn_label: String, epoch_id: u64 },
    CommitEpoch { table: TableId, token: Vec<u8> },
    AbortByLabel { table: TableId, txn_label: String, token: Option<Vec<u8>> },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SidecarControlResp {
    Error { message: String },
    Tables(Vec<TableId>),
    Spec(Option<SidecarTableSpecWire>),
    Split(Option<(u64, Vec<u8>, Vec<u8>)>),
    SplitBatches { batch_count: usize },
    Fence { cursor: OpaqueCursor, exported_snapshot_id: Option<String> },
    Cdc(SidecarCdcWire),
    Unit,
    RowsWritten(u64),
    Prepared(Vec<u8>),
    Committed { epoch_or_version: u64, physical_rows_written: u64, skipped_duplicate: bool },
}
