//! Engine-Wide Schema Planner, Case Normalizer, PK Guard, Rename Validator & Dynamic Column Capper.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_core::CoreError;

use crate::model::{
    extract_logical_type, with_logical_type, CommitGuarantee, ConnectorError, LogicalType,
    SinkCapabilities, SourceCapabilities, TableSpec, WriteMode,
};

pub const OVERFLOW_JSON_COLUMN: &str = "_overflow_json";

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub enum DropColumnPolicy {
    Apply,
    #[default]
    KeepNullable,
    Reject,
}

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub enum CasePolicy {
    #[default]
    Preserve,
    Lowercase,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ColumnEvolution {
    AddColumn { field: Field },
    WidenType { name: String, from: DataType, to: DataType },
    WidenLength { name: String, from: u32, to: u32 },
    RenameColumn { from: String, to: String },
    RelaxNullable { name: String },
    DropColumn { name: String },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TableSchemaPlan {
    NoOp,
    CreateTable { schema: SchemaRef, pk_columns: Vec<String> },
    Evolve(Vec<ColumnEvolution>),
}

fn conflict(reason: impl Into<String>) -> ConnectorError {
    ConnectorError::Core(CoreError::SchemaConflict { reason: reason.into() })
}

/// Applies validated [`ColumnEvolution`] steps onto `existing` to produce the evolved [`SchemaRef`].
pub fn apply_evolutions_to_schema(existing: Option<&Schema>, actions: &[ColumnEvolution]) -> SchemaRef {
    let mut fields: Vec<Arc<Field>> =
        existing.map(|s| s.fields().iter().cloned().collect()).unwrap_or_default();
    for act in actions {
        match act {
            ColumnEvolution::AddColumn { field } => fields.push(Arc::new(field.clone())),
            ColumnEvolution::WidenType { name, to, .. } => {
                if let Some(slot) = fields.iter_mut().find(|f| f.name() == name) {
                    let mut nf = Field::new(name, to.clone(), slot.is_nullable());
                    nf.set_metadata(slot.metadata().clone());
                    *slot = Arc::new(nf);
                }
            }
            ColumnEvolution::WidenLength { name, to, .. } => {
                if let Some(slot) = fields.iter_mut().find(|f| f.name() == name) {
                    let mut nf = Field::new(name, slot.data_type().clone(), slot.is_nullable());
                    nf.set_metadata(slot.metadata().clone());
                    *slot = Arc::new(with_logical_type(nf, LogicalType::Varchar(*to)));
                }
            }
            ColumnEvolution::RenameColumn { from, to } => {
                if let Some(slot) = fields.iter_mut().find(|f| f.name() == from) {
                    let mut nf = Field::new(to, slot.data_type().clone(), slot.is_nullable());
                    nf.set_metadata(slot.metadata().clone());
                    *slot = Arc::new(nf);
                }
            }
            ColumnEvolution::RelaxNullable { name } => {
                if let Some(slot) = fields.iter_mut().find(|f| f.name() == name) {
                    let mut nf = Field::new(name, slot.data_type().clone(), true);
                    nf.set_metadata(slot.metadata().clone());
                    *slot = Arc::new(nf);
                }
            }
            ColumnEvolution::DropColumn { name } => fields.retain(|f| f.name() != name),
        }
    }
    Arc::new(Schema::new(fields))
}

pub fn normalize_schema_identifiers(
    schema: &Schema, policy: CasePolicy, sink_case_sensitive: bool,
) -> Result<SchemaRef, ConnectorError> {
    let mut seen_ci: HashMap<String, String> = HashMap::with_capacity(schema.fields().len());
    let mut out_fields = Vec::with_capacity(schema.fields().len());
    for f in schema.fields() {
        let mapped = match policy {
            CasePolicy::Preserve => f.name().clone(),
            CasePolicy::Lowercase => f.name().to_ascii_lowercase(),
        };
        let key = if sink_case_sensitive && policy == CasePolicy::Preserve { mapped.clone() } else { mapped.to_ascii_lowercase() };
        if let Some(prev_orig) = seen_ci.insert(key, f.name().clone()) {
            return Err(conflict(format!("column identifier collision after case normalization: '{}' vs '{}'", prev_orig, f.name())));
        }
        let mut nf = Field::new(mapped, f.data_type().clone(), f.is_nullable());
        nf.set_metadata(f.metadata().clone());
        out_fields.push(nf);
    }
    Ok(Arc::new(Schema::new_with_metadata(out_fields, schema.metadata().clone())))
}

pub fn normalize_table_spec(spec: &TableSpec, policy: CasePolicy, sink_case_sensitive: bool) -> Result<TableSpec, ConnectorError> {
    let norm_schema = normalize_schema_identifiers(&spec.schema, policy, sink_case_sensitive)?;
    let map_name = |s: &String| match policy { CasePolicy::Preserve => s.clone(), CasePolicy::Lowercase => s.to_ascii_lowercase() };
    let mut out = spec.clone();
    out.schema = norm_schema;
    out.pk_columns = spec.pk_columns.iter().map(map_name).collect();
    out.partition_columns = spec.partition_columns.iter().map(map_name).collect();
    Ok(out)
}

pub fn is_safe_arrow_widening(from: &DataType, to: &DataType) -> bool {
    use DataType as D;
    if from == to {
        return true;
    }
    match (from, to) {
        (D::Int8, D::Int16 | D::Int32 | D::Int64)
        | (D::Int16, D::Int32 | D::Int64)
        | (D::Int32, D::Int64)
        | (D::UInt8, D::Int16 | D::Int32 | D::Int64 | D::UInt16 | D::UInt32 | D::UInt64)
        | (D::UInt16, D::Int32 | D::Int64 | D::UInt32 | D::UInt64)
        | (D::UInt32, D::Int64 | D::UInt64)
        | (D::Float32, D::Float64)
        | (D::Utf8, D::Utf8View | D::LargeUtf8)
        | (D::Utf8View, D::Utf8 | D::LargeUtf8)
        | (D::Binary, D::BinaryView | D::LargeBinary)
        | (D::BinaryView, D::Binary | D::LargeBinary) => true,
        (D::Decimal128(p1, s1), D::Decimal128(p2, s2)) => s1 == s2 && p2 >= p1 && *p2 <= 38,
        _ => false,
    }
}

fn varchar_bound(field: &Field) -> Option<u32> {
    match extract_logical_type(field) {
        Some(LogicalType::Varchar(n) | LogicalType::Char(n)) => Some(n),
        _ => None,
    }
}

pub fn diff_table_schema(
    existing: Option<&Schema>,
    incoming: &Schema,
    pk_columns: &[String],
    drop_policy: DropColumnPolicy,
) -> Result<TableSchemaPlan, ConnectorError> {
    diff_table_schema_with_renames(existing, incoming, pk_columns, drop_policy, &BTreeMap::new())
}

/// Computes a validated [`TableSchemaPlan`] enforcing PK immutability, bijective non-colliding
/// `rename_map`, topological `DropColumn -> RenameColumn -> Widen -> AddColumn` ordering,
/// and `LogicalType::Varchar(n)` length widening.
pub fn diff_table_schema_with_renames(
    existing: Option<&Schema>,
    incoming: &Schema,
    pk_columns: &[String],
    drop_policy: DropColumnPolicy,
    rename_map: &BTreeMap<String, String>,
) -> Result<TableSchemaPlan, ConnectorError> {
    if incoming.fields().is_empty() {
        return Err(ConnectorError::InvalidInput("incoming table schema has zero columns".into()));
    }
    let mut seen_inc = HashSet::with_capacity(incoming.fields().len());
    for f in incoming.fields() {
        if !seen_inc.insert(f.name().as_str()) {
            return Err(conflict(format!("duplicate incoming column '{}'", f.name())));
        }
    }
    for pk in pk_columns {
        if incoming.index_of(pk).is_err() {
            return Err(conflict(format!("primary key column '{pk}' missing from incoming schema")));
        }
    }
    let Some(cur) = existing else {
        return Ok(TableSchemaPlan::CreateTable {
            schema: Arc::new(incoming.clone()),
            pk_columns: pk_columns.to_vec(),
        });
    };

    let cur_map: HashMap<&str, &Field> =
        cur.fields().iter().map(|f| (f.name().as_str(), f.as_ref())).collect();
    let pk_set: HashSet<&str> = pk_columns.iter().map(String::as_str).collect();

    // Validate rename_map bijection, source existence, PK rename prohibition, and chain conflicts
    let mut reverse_rename: HashMap<&str, &str> = HashMap::with_capacity(rename_map.len());
    for (old_n, new_n) in rename_map {
        if old_n == new_n {
            continue;
        }
        if !cur_map.contains_key(old_n.as_str()) {
            return Err(conflict(format!("rename_map source column '{old_n}' missing in target")));
        }
        if pk_set.contains(old_n.as_str()) || pk_set.contains(new_n.as_str()) {
            return Err(conflict(format!("renaming primary key ('{old_n}' -> '{new_n}') forbidden")));
        }
        if rename_map.contains_key(new_n.as_str()) {
            return Err(conflict(format!("chained/cyclic rename involving '{new_n}' is forbidden")));
        }
        if reverse_rename.insert(new_n.as_str(), old_n.as_str()).is_some() {
            return Err(conflict(format!("many-to-one rename collision onto column '{new_n}'")));
        }
    }

    let mut matched_cur: HashSet<&str> = HashSet::with_capacity(incoming.fields().len());
    let (mut renames, mut widens, mut adds) = (Vec::new(), Vec::new(), Vec::new());

    for f in incoming.fields() {
        let lookup_name = reverse_rename.get(f.name().as_str()).copied().unwrap_or(f.name().as_str());
        if let Some(prev) = cur_map.get(lookup_name) {
            matched_cur.insert(lookup_name);
            if lookup_name != f.name().as_str() {
                renames.push(ColumnEvolution::RenameColumn {
                    from: lookup_name.to_string(),
                    to: f.name().clone(),
                });
            }
            if prev.data_type() != f.data_type() {
                if pk_set.contains(f.name().as_str()) {
                    return Err(conflict(format!("primary key '{}' type mutation forbidden", f.name())));
                }
                if is_safe_arrow_widening(prev.data_type(), f.data_type()) {
                    widens.push(ColumnEvolution::WidenType {
                        name: f.name().clone(), from: prev.data_type().clone(), to: f.data_type().clone(),
                    });
                } else {
                    return Err(conflict(format!(
                        "incompatible column '{}' type change: {:?} -> {:?}", f.name(), prev.data_type(), f.data_type()
                    )));
                }
            }
            if !prev.is_nullable() && f.is_nullable() && !pk_set.contains(f.name().as_str()) {
                widens.push(ColumnEvolution::RelaxNullable { name: f.name().clone() });
            }
            if let (Some(old_len), Some(new_len)) = (varchar_bound(prev), varchar_bound(f)) {
                if new_len > old_len {
                    if pk_set.contains(f.name().as_str()) {
                        return Err(conflict(format!("primary key varchar '{}' length mutation forbidden", f.name())));
                    }
                    widens.push(ColumnEvolution::WidenLength { name: f.name().clone(), from: old_len, to: new_len });
                } else if new_len < old_len {
                    return Err(conflict(format!("narrowing varchar '{}' length: {old_len} -> {new_len}", f.name())));
                }
            }
        } else {
            let mut nullable_field = Field::new(f.name(), f.data_type().clone(), true);
            nullable_field.set_metadata(f.metadata().clone());
            adds.push(ColumnEvolution::AddColumn { field: nullable_field });
        }
    }

    let mut drops = Vec::new();
    let mut retained_unmatched: HashSet<&str> = HashSet::new();
    for f in cur.fields() {
        if !matched_cur.contains(f.name().as_str()) {
            if pk_set.contains(f.name().as_str()) {
                return Err(conflict(format!("dropping primary key '{}' is forbidden", f.name())));
            }
            match drop_policy {
                DropColumnPolicy::Apply => {
                    drops.push(ColumnEvolution::DropColumn { name: f.name().clone() });
                }
                DropColumnPolicy::KeepNullable => {
                    retained_unmatched.insert(f.name().as_str());
                    if !f.is_nullable() {
                        widens.push(ColumnEvolution::RelaxNullable { name: f.name().clone() });
                    }
                }
                DropColumnPolicy::Reject => {
                    return Err(conflict(format!(
                        "source dropped column '{}' under DropColumnPolicy::Reject",
                        f.name()
                    )));
                }
            }
        }
    }

    for act in &renames {
        if let ColumnEvolution::RenameColumn { to, .. } = act {
            if retained_unmatched.contains(to.as_str()) {
                return Err(conflict(format!(
                    "cannot rename onto column '{to}' while old '{to}' is retained under KeepNullable"
                )));
            }
        }
    }

    // Topological DDL order: DropColumn FIRST (frees old name if renamed onto), then Rename, Widen, Add!
    let mut actions = Vec::with_capacity(drops.len() + renames.len() + widens.len() + adds.len());
    actions.extend(drops);
    actions.extend(renames);
    actions.extend(widens);
    actions.extend(adds);
    Ok(if actions.is_empty() { TableSchemaPlan::NoOp } else { TableSchemaPlan::Evolve(actions) })
}

pub fn preflight_validate_pipeline(
    source_caps: SourceCapabilities,
    sink_caps: SinkCapabilities,
    spec: &TableSpec,
    write_mode: &WriteMode,
    has_cdc_mutations: bool,
    require_exact_once: bool,
) -> Result<(), ConnectorError> {
    if matches!(write_mode, WriteMode::OverwritePartition(_)) && !sink_caps.supports_partition_overwrite {
        return Err(ConnectorError::PreflightRejected(format!(
            "table '{}': WriteMode::OverwritePartition requires sink capability supports_partition_overwrite", spec.id
        )));
    }
    if has_cdc_mutations
        && !source_caps.emits_unchanged_large_cols
        && !sink_caps.supports_partial_column_update
    {
        return Err(ConnectorError::PreflightRejected(format!(
            "table '{}': source omits unchanged large/TOAST columns while sink requires full-row rewrite; \
             enable full row image (e.g. REPLICA IDENTITY FULL / updateLookup) or partial update",
            spec.id
        )));
    }
    if has_cdc_mutations && spec.pk_columns.is_empty() && *write_mode == WriteMode::Upsert {
        if !source_caps.emits_full_before_image {
            return Err(ConnectorError::PreflightRejected(format!(
                "keyless table '{}' with CDC UPDATE/DELETE requires source full before-image",
                spec.id
            )));
        }
        if !sink_caps.supports_exact_keyless_delete {
            let hint = if sink_caps.accepts_ordered_op_stream {
                "switch to WriteMode::Append (ordered changelog) or define a primary key"
            } else { "define a primary key or use a sink supporting ordered changelog / exact keyless deletes" };
            return Err(ConnectorError::PreflightRejected(format!(
                "keyless table '{}' cannot execute UPDATE/DELETE without exact duplicate deletion; {hint}", spec.id
            )));
        }
    }
    if require_exact_once && sink_caps.commit_guarantee == CommitGuarantee::AtLeastOnce {
        return Err(ConnectorError::PreflightRejected(format!(
            "table '{}' on sink providing only CommitGuarantee::AtLeastOnce cannot satisfy require_exact_once=true",
            spec.id
        )));
    }
    Ok(())
}

pub fn cap_dynamic_document_columns(
    existing_cols: &[Field],
    discovered_fields: &[Field],
    max_expanded_columns: usize,
) -> (SchemaRef, Vec<String>) {
    let cap = max_expanded_columns.max(1);
    let mut kept: Vec<Field> =
        existing_cols.iter().filter(|f| f.name() != OVERFLOW_JSON_COLUMN).cloned().collect();
    let mut by_name: HashMap<String, DataType> =
        kept.iter().map(|f| (f.name().clone(), f.data_type().clone())).collect();
    let mut overflowed_keys = Vec::new();
    let mut needs_overflow_col = existing_cols.iter().any(|f| f.name() == OVERFLOW_JSON_COLUMN);

    for cand in discovered_fields {
        if cand.name() == OVERFLOW_JSON_COLUMN {
            needs_overflow_col = true;
            continue;
        }
        if let Some(existing_dt) = by_name.get(cand.name()) {
            if existing_dt != cand.data_type() && !is_safe_arrow_widening(existing_dt, cand.data_type()) {
                overflowed_keys.push(cand.name().clone());
                needs_overflow_col = true;
            }
        } else if kept.len() < cap {
            by_name.insert(cand.name().clone(), cand.data_type().clone());
            kept.push(Field::new(cand.name(), cand.data_type().clone(), true).with_metadata(cand.metadata().clone()));
        } else {
            overflowed_keys.push(cand.name().clone());
            needs_overflow_col = true;
        }
    }
    if needs_overflow_col {
        kept.push(with_logical_type(
            Field::new(OVERFLOW_JSON_COLUMN, DataType::Utf8View, true),
            LogicalType::Json,
        ));
    }
    (Arc::new(Schema::new(kept)), overflowed_keys)
}
