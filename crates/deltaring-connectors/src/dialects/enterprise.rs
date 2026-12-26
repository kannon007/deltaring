//! Enterprise DDL, Staging, Partial-Merge & Ledger Extensions for [`SqlServerDialect`] and [`OracleDialect`].

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{Field, Schema};
use deltaring_connector::{ColumnEvolution, ConnectorError, RdbmsDialect, TableId, TableSpec};

use super::adapter::AdbcDialectExecutor;
use super::{quote_pks_with_case, validate_mssql_ident, OracleDialect, SqlServerDialect};

pub(crate) const DIALECT_LEDGER_TABLE: &str = "_deltaring_sink_commits";

pub(crate) fn validate_dialect_txn_label(label: &str) -> Result<&str, ConnectorError> {
    if label.is_empty()
        || label.len() > 192
        || !label.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b':' | b'$' | b'#'))
    {
        return Err(ConnectorError::InvalidInput(format!("unsafe transaction label '{label}'")));
    }
    Ok(label)
}

pub trait EnterpriseRdbmsDialect: RdbmsDialect {
    fn case_sensitive_identifiers(&self) -> bool;
    fn stage_table_name(&self) -> &'static str;
    fn build_lookahead_split_query(
        &self,
        spec: &TableSpec,
        has_cursor: bool,
        target_rows: usize,
    ) -> Result<String, ConnectorError>;
    fn rename_next_split_params(&self, low_rb: &RecordBatch) -> Result<RecordBatch, ConnectorError>;
    fn render_create_table_sql(&self, spec: &TableSpec) -> Result<String, ConnectorError>;
    fn render_alter_table_sql(
        &self,
        table: &TableId,
        target_schema: Option<&Schema>,
        actions: &[ColumnEvolution],
    ) -> Result<Vec<String>, ConnectorError>;
    fn render_create_ledger_sql(&self, namespace: &str) -> Result<String, ConnectorError>;
    fn render_check_ledger_sql(&self, namespace: &str, clean_label: &str) -> Result<String, ConnectorError>;
    fn render_insert_ledger_sql(&self, namespace: &str, clean_label: &str, epoch_id: u64) -> Result<String, ConnectorError>;
    fn render_create_stage_sql(&self, schema: &Schema, pk_columns: &[String]) -> Result<String, ConnectorError>;
    fn render_drop_stage_sql(&self) -> &'static str;
    fn render_partial_upsert_sql(
        &self,
        table: &TableId,
        kept_schema: &Schema,
        pk_columns: &[String],
    ) -> Result<String, ConnectorError>;
    fn build_lookahead_split_query_with_ctx(
        &self, spec: &TableSpec, has_cursor: bool, target_rows: usize, _scn: Option<u64>, _rv_col: Option<&str>,
    ) -> Result<String, ConnectorError> {
        self.build_lookahead_split_query(spec, has_cursor, target_rows)
    }
    fn resolve_snapshot_scn(&self, _exec: &mut dyn AdbcDialectExecutor) -> Result<Option<u64>, ConnectorError> { Ok(None) }
    fn begin_snapshot_isolation_sql(&self) -> Option<&'static str> { None }
    fn rowversion_column_name(&self) -> Option<&str> { None }
    fn resolve_rowversion_upper(&self, _exec: &mut dyn AdbcDialectExecutor) -> Result<Option<u64>, ConnectorError> { Ok(None) }
    fn build_rowid_lookahead_query(&self, _spec: &TableSpec, _has_cursor: bool, _rows: usize, _scn: Option<u64>) -> Result<Option<String>, ConnectorError> { Ok(None) }
}

fn render_pk_safe_type<D: EnterpriseRdbmsDialect>(
    d: &D,
    f: &Field,
    is_pk: bool,
) -> Result<String, ConnectorError> {
    let raw = d.render_sql_type(f)?;
    if !is_pk {
        return Ok(raw);
    }
    Ok(match (d.dialect_name(), raw.as_str()) {
        ("mssql", "NVARCHAR(MAX)") => "NVARCHAR(450)".into(),
        ("mssql", "VARBINARY(MAX)") => "VARBINARY(900)".into(),
        ("oracle", "CLOB") => "VARCHAR2(1000 CHAR)".into(),
        ("oracle", "BLOB") => "RAW(2000)".into(),
        _ => raw,
    })
}

fn render_common_col_defs<D: EnterpriseRdbmsDialect>(
    d: &D,
    schema: &Schema,
    pk_columns: &[String],
) -> Result<Vec<String>, ConnectorError> {
    if schema.fields().is_empty() {
        return Err(ConnectorError::InvalidInput("cannot create 0-column RDBMS table".into()));
    }
    let cs = d.case_sensitive_identifiers();
    let is_pk_col = |name: &str| {
        pk_columns.iter().any(|k| if cs { k == name } else { k.eq_ignore_ascii_case(name) })
    };
    let mut defs = Vec::with_capacity(schema.fields().len() + 1);
    for f in schema.fields() {
        let qc = d.quote_ident(f.name())?;
        let pk_flag = is_pk_col(f.name());
        let ty = render_pk_safe_type(d, f, pk_flag)?;
        let nn = if pk_flag || !f.is_nullable() { " NOT NULL" } else { "" };
        defs.push(format!("{qc} {ty}{nn}"));
    }
    Ok(defs)
}

fn render_common_partial_merge<D: EnterpriseRdbmsDialect>(
    d: &D,
    table: &TableId,
    kept_schema: &Schema,
    pk_columns: &[String],
    semi: &str,
) -> Result<String, ConnectorError> {
    let cs = d.case_sensitive_identifiers();
    let spec = TableSpec::new(table.clone(), Arc::new(kept_schema.clone()), pk_columns.to_vec());
    let (ns, tbl) = (d.quote_ident(&table.namespace)?, d.quote_ident(&table.name)?);
    let qpks = quote_pks_with_case(d, &spec, cs)?;
    let is_pk = |name: &str| {
        pk_columns.iter().any(|k| if cs { k == name } else { k.eq_ignore_ascii_case(name) })
    };
    let on = qpks.iter().map(|k| format!("t.{k} = s.{k}")).collect::<Vec<_>>().join(" AND ");
    let mut all_q = Vec::with_capacity(kept_schema.fields().len());
    let mut non_pk_q = Vec::new();
    for f in kept_schema.fields() {
        let qc = d.quote_ident(f.name())?;
        if !is_pk(f.name()) {
            non_pk_q.push(qc.clone());
        }
        all_q.push(qc);
    }
    let matched = if non_pk_q.is_empty() {
        String::new()
    } else {
        let sets = non_pk_q.iter().map(|c| format!("t.{c} = s.{c}")).collect::<Vec<_>>().join(", ");
        format!(" WHEN MATCHED THEN UPDATE SET {sets}")
    };
    let ins_c = all_q.join(", ");
    let ins_v = all_q.iter().map(|c| format!("s.{c}")).collect::<Vec<_>>().join(", ");
    let hint = if d.dialect_name() == "mssql" { " WITH (HOLDLOCK)" } else { "" };
    let st = d.stage_table_name();
    Ok(format!(
        "MERGE INTO {ns}.{tbl}{hint} t USING {st} s ON ({on}){matched} \
         WHEN NOT MATCHED THEN INSERT ({ins_c}) VALUES ({ins_v}){semi}"
    ))
}

impl EnterpriseRdbmsDialect for SqlServerDialect {
    fn case_sensitive_identifiers(&self) -> bool { false }
    fn stage_table_name(&self) -> &'static str { "#stage" }

    fn build_lookahead_split_query(&self, spec: &TableSpec, has_cursor: bool, target_rows: usize) -> Result<String, ConnectorError> {
        self.render_next_split_sql(spec, has_cursor, target_rows, 2, self.rowversion_column())
    }
    fn build_lookahead_split_query_with_ctx(&self, spec: &TableSpec, has_cursor: bool, target_rows: usize, _scn: Option<u64>, rv_col: Option<&str>) -> Result<String, ConnectorError> {
        self.render_next_split_sql(spec, has_cursor, target_rows, 2, rv_col.or_else(|| self.rowversion_column()))
    }
    fn begin_snapshot_isolation_sql(&self) -> Option<&'static str> { self.snapshot_isolation().then_some(Self::begin_snapshot_tx_sql()) }
    fn rowversion_column_name(&self) -> Option<&str> { self.rowversion_column() }
    fn resolve_rowversion_upper(&self, exec: &mut dyn AdbcDialectExecutor) -> Result<Option<u64>, ConnectorError> {
        if self.rowversion_column().is_some() { Ok(Some(Self::resolve_safe_rowversion_upper(exec)?)) } else { Ok(None) }
    }

    fn rename_next_split_params(&self, low_rb: &RecordBatch) -> Result<RecordBatch, ConnectorError> {
        let fields: Vec<Field> = low_rb
            .schema()
            .fields()
            .iter()
            .enumerate()
            .map(|(i, f)| Field::new(format!("p{}", i + 1), f.data_type().clone(), f.is_nullable()))
            .collect();
        RecordBatch::try_new(Arc::new(Schema::new(fields)), low_rb.columns().to_vec())
            .map_err(|e| ConnectorError::Protocol(e.to_string()))
    }

    fn render_create_table_sql(&self, spec: &TableSpec) -> Result<String, ConnectorError> {
        let (ns, tbl) = (self.quote_ident(&spec.id.namespace)?, self.quote_ident(&spec.id.name)?);
        let mut defs = render_common_col_defs(self, &spec.schema, &spec.pk_columns)?;
        if !spec.pk_columns.is_empty() {
            let qpks = quote_pks_with_case(self, spec, false)?;
            defs.push(format!("PRIMARY KEY ({})", qpks.join(", ")));
        }
        Ok(format!("CREATE TABLE {ns}.{tbl} ({});", defs.join(", ")))
    }

    fn render_alter_table_sql(
        &self,
        table: &TableId,
        target_schema: Option<&Schema>,
        actions: &[ColumnEvolution],
    ) -> Result<Vec<String>, ConnectorError> {
        let (ns, tbl) = (self.quote_ident(&table.namespace)?, self.quote_ident(&table.name)?);
        let find_field = |n: &str| {
            target_schema.and_then(|s| s.fields().iter().find(|f| f.name().eq_ignore_ascii_case(n)).map(AsRef::as_ref))
        };
        let mut out = Vec::with_capacity(actions.len());
        for act in actions {
            match act {
                ColumnEvolution::AddColumn { field } => {
                    out.push(format!("ALTER TABLE {ns}.{tbl} ADD {} {} NULL;", self.quote_ident(field.name())?, self.render_sql_type(field)?));
                }
                ColumnEvolution::WidenType { name, to, .. } => {
                    let existing_nn = find_field(name).is_some_and(|f| !f.is_nullable());
                    let null_kw = if existing_nn { "NOT NULL" } else { "NULL" };
                    let ty = self.render_sql_type(&Field::new(name, to.clone(), !existing_nn))?;
                    out.push(format!("ALTER TABLE {ns}.{tbl} ALTER COLUMN {} {ty} {null_kw};", self.quote_ident(name)?));
                }
                ColumnEvolution::WidenLength { name, to, .. } => {
                    let existing_nn = find_field(name).is_some_and(|f| !f.is_nullable());
                    let null_kw = if existing_nn { "NOT NULL" } else { "NULL" };
                    let ty = if *to <= 4000 { format!("NVARCHAR({to})") } else { "NVARCHAR(MAX)".into() };
                    out.push(format!("ALTER TABLE {ns}.{tbl} ALTER COLUMN {} {ty} {null_kw};", self.quote_ident(name)?));
                }
                ColumnEvolution::RenameColumn { from, to } => {
                    let q_from = self.quote_ident(from)?;
                    let clean_to = validate_mssql_ident(to)?.replace('\'', "''");
                    let obj = format!("{ns}.{tbl}.{q_from}").replace('\'', "''");
                    out.push(format!("EXEC sp_rename N'{obj}', N'{clean_to}', 'COLUMN';"));
                }
                ColumnEvolution::RelaxNullable { name } => {
                    let ty = find_field(name)
                        .map(|f| self.render_sql_type(f))
                        .transpose()?
                        .ok_or_else(|| {
                            ConnectorError::InvalidInput(format!(
                                "SQL Server RelaxNullable on '{name}' requires target table schema to preserve column type"
                            ))
                        })?;
                    out.push(format!("ALTER TABLE {ns}.{tbl} ALTER COLUMN {} {ty} NULL;", self.quote_ident(name)?));
                }
                ColumnEvolution::DropColumn { name } => {
                    out.push(format!("ALTER TABLE {ns}.{tbl} DROP COLUMN {};", self.quote_ident(name)?));
                }
            }
        }
        Ok(out)
    }

    fn render_create_ledger_sql(&self, namespace: &str) -> Result<String, ConnectorError> {
        let ns = self.quote_ident(namespace)?;
        let obj = format!("{ns}.[{DIALECT_LEDGER_TABLE}]").replace('\'', "''");
        Ok(format!(
            "IF OBJECT_ID(N'{obj}', N'U') IS NULL \
             CREATE TABLE {ns}.[{DIALECT_LEDGER_TABLE}] ([txn_label] NVARCHAR(256) NOT NULL PRIMARY KEY, [epoch_id] BIGINT NOT NULL);"
        ))
    }

    fn render_check_ledger_sql(&self, namespace: &str, clean_label: &str) -> Result<String, ConnectorError> {
        let ns = self.quote_ident(namespace)?;
        Ok(format!("SELECT TOP 1 1 FROM {ns}.[{DIALECT_LEDGER_TABLE}] WHERE [txn_label] = N'{clean_label}';"))
    }

    fn render_insert_ledger_sql(&self, namespace: &str, clean_label: &str, epoch_id: u64) -> Result<String, ConnectorError> {
        let ns = self.quote_ident(namespace)?;
        Ok(format!("INSERT INTO {ns}.[{DIALECT_LEDGER_TABLE}] ([txn_label], [epoch_id]) VALUES (N'{clean_label}', {epoch_id});"))
    }

    fn render_create_stage_sql(&self, schema: &Schema, pk_columns: &[String]) -> Result<String, ConnectorError> {
        let defs: Vec<String> = schema
            .fields()
            .iter()
            .map(|f| {
                let is_pk = pk_columns.iter().any(|k| k.eq_ignore_ascii_case(f.name()));
                Ok(format!("{} {} NULL", self.quote_ident(f.name())?, render_pk_safe_type(self, f, is_pk)?))
            })
            .collect::<Result<_, ConnectorError>>()?;
        Ok(format!("CREATE TABLE #stage ({});", defs.join(", ")))
    }

    fn render_drop_stage_sql(&self) -> &'static str { "DROP TABLE #stage;" }

    fn render_partial_upsert_sql(&self, table: &TableId, kept: &Schema, pks: &[String]) -> Result<String, ConnectorError> {
        render_common_partial_merge(self, table, kept, pks, ";")
    }
}

impl EnterpriseRdbmsDialect for OracleDialect {
    fn case_sensitive_identifiers(&self) -> bool { true }
    fn stage_table_name(&self) -> &'static str { "ora$ptt_stage_tmp" }

    fn build_lookahead_split_query(&self, spec: &TableSpec, has_cursor: bool, target_rows: usize) -> Result<String, ConnectorError> {
        self.render_next_split_sql(spec, has_cursor, target_rows, 2, None)
    }
    fn build_lookahead_split_query_with_ctx(&self, spec: &TableSpec, has_cursor: bool, target_rows: usize, scn: Option<u64>, _rv_col: Option<&str>) -> Result<String, ConnectorError> {
        self.render_next_split_sql(spec, has_cursor, target_rows, 2, scn)
    }
    fn resolve_snapshot_scn(&self, exec: &mut dyn AdbcDialectExecutor) -> Result<Option<u64>, ConnectorError> {
        Ok(Some(match self.snapshot_scn() { Some(s) => s, None => Self::resolve_snapshot_scn(exec)? }))
    }
    fn build_rowid_lookahead_query(&self, spec: &TableSpec, has_cursor: bool, rows: usize, scn: Option<u64>) -> Result<Option<String>, ConnectorError> {
        Ok(Some(self.build_rowid_lookahead_split_query(spec, has_cursor, rows, 2, scn)?))
    }

    fn rename_next_split_params(&self, low_rb: &RecordBatch) -> Result<RecordBatch, ConnectorError> {
        let fields: Vec<Field> = low_rb
            .schema()
            .fields()
            .iter()
            .enumerate()
            .map(|(i, f)| Field::new(format!("low{i}"), f.data_type().clone(), f.is_nullable()))
            .collect();
        RecordBatch::try_new(Arc::new(Schema::new(fields)), low_rb.columns().to_vec())
            .map_err(|e| ConnectorError::Protocol(e.to_string()))
    }

    fn render_create_table_sql(&self, spec: &TableSpec) -> Result<String, ConnectorError> {
        let (ns, tbl) = (self.quote_ident(&spec.id.namespace)?, self.quote_ident(&spec.id.name)?);
        let mut defs = render_common_col_defs(self, &spec.schema, &spec.pk_columns)?;
        if !spec.pk_columns.is_empty() {
            let qpks = quote_pks_with_case(self, spec, true)?;
            defs.push(format!("PRIMARY KEY ({})", qpks.join(", ")));
        }
        Ok(format!("CREATE TABLE {ns}.{tbl} ({})", defs.join(", ")))
    }

    fn render_alter_table_sql(
        &self,
        table: &TableId,
        _target_schema: Option<&Schema>,
        actions: &[ColumnEvolution],
    ) -> Result<Vec<String>, ConnectorError> {
        let (ns, tbl) = (self.quote_ident(&table.namespace)?, self.quote_ident(&table.name)?);
        let mut out = Vec::with_capacity(actions.len());
        for act in actions {
            match act {
                ColumnEvolution::AddColumn { field } => {
                    out.push(format!("ALTER TABLE {ns}.{tbl} ADD ({} {})", self.quote_ident(field.name())?, self.render_sql_type(field)?));
                }
                ColumnEvolution::WidenType { name, to, .. } => {
                    let ty = self.render_sql_type(&Field::new(name, to.clone(), true))?;
                    if matches!(ty.as_str(), "CLOB" | "BLOB") {
                        return Err(ConnectorError::Core(deltaring_core::CoreError::SchemaConflict {
                            reason: format!("Oracle cannot ALTER TABLE MODIFY column '{name}' in-place to {ty} (ORA-22858)"),
                        }));
                    }
                    out.push(format!("ALTER TABLE {ns}.{tbl} MODIFY ({} {ty})", self.quote_ident(name)?));
                }
                ColumnEvolution::WidenLength { name, to, .. } => {
                    if *to > 4000 {
                        return Err(ConnectorError::Core(deltaring_core::CoreError::SchemaConflict {
                            reason: format!("Oracle cannot ALTER TABLE MODIFY VARCHAR2 column '{name}' to CLOB (>4000 chars, ORA-22858)"),
                        }));
                    }
                    out.push(format!("ALTER TABLE {ns}.{tbl} MODIFY ({} VARCHAR2({to} CHAR))", self.quote_ident(name)?));
                }
                ColumnEvolution::RenameColumn { from, to } => {
                    out.push(format!("ALTER TABLE {ns}.{tbl} RENAME COLUMN {} TO {}", self.quote_ident(from)?, self.quote_ident(to)?));
                }
                ColumnEvolution::RelaxNullable { name } => {
                    out.push(format!("ALTER TABLE {ns}.{tbl} MODIFY ({} NULL)", self.quote_ident(name)?));
                }
                ColumnEvolution::DropColumn { name } => {
                    out.push(format!("ALTER TABLE {ns}.{tbl} DROP COLUMN {}", self.quote_ident(name)?));
                }
            }
        }
        Ok(out)
    }

    fn render_create_ledger_sql(&self, namespace: &str) -> Result<String, ConnectorError> {
        let ns = self.quote_ident(namespace)?;
        Ok(format!(
            "CREATE TABLE {ns}.\"{DIALECT_LEDGER_TABLE}\" (\"txn_label\" VARCHAR2(256 CHAR) PRIMARY KEY, \"epoch_id\" NUMBER(19) NOT NULL)"
        ))
    }

    fn render_check_ledger_sql(&self, namespace: &str, clean_label: &str) -> Result<String, ConnectorError> {
        let ns = self.quote_ident(namespace)?;
        Ok(format!("SELECT 1 FROM {ns}.\"{DIALECT_LEDGER_TABLE}\" WHERE \"txn_label\" = '{clean_label}' FETCH FIRST 1 ROWS ONLY"))
    }

    fn render_insert_ledger_sql(&self, namespace: &str, clean_label: &str, epoch_id: u64) -> Result<String, ConnectorError> {
        let ns = self.quote_ident(namespace)?;
        Ok(format!("INSERT INTO {ns}.\"{DIALECT_LEDGER_TABLE}\" (\"txn_label\", \"epoch_id\") VALUES ('{clean_label}', {epoch_id})"))
    }

    fn render_create_stage_sql(&self, schema: &Schema, pk_columns: &[String]) -> Result<String, ConnectorError> {
        let defs: Vec<String> = schema
            .fields()
            .iter()
            .map(|f| {
                let is_pk = pk_columns.iter().any(|k| k == f.name());
                Ok(format!("{} {}", self.quote_ident(f.name())?, render_pk_safe_type(self, f, is_pk)?))
            })
            .collect::<Result<_, ConnectorError>>()?;
        Ok(format!("CREATE PRIVATE TEMPORARY TABLE ora$ptt_stage_tmp ({}) ON COMMIT DROP DEFINITION", defs.join(", ")))
    }

    /// Oracle 18c+ `DROP TABLE ora$ptt_stage_tmp` drops the private temporary table without
    /// implicitly committing the enclosing user transaction, allowing multiple `write_op` calls per epoch (`C-05`).
    fn render_drop_stage_sql(&self) -> &'static str { "DROP TABLE ora$ptt_stage_tmp" }

    fn render_partial_upsert_sql(&self, table: &TableId, kept: &Schema, pks: &[String]) -> Result<String, ConnectorError> {
        render_common_partial_merge(self, table, kept, pks, "")
    }
}
