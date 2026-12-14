//! Table schema JSON/inline loader & SQL text resolver for `deltaring-cli`.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, SchemaRef};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SchemaFile {
    tables: BTreeMap<String, Vec<SchemaFieldSpec>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SchemaFieldSpec {
    name: String,
    data_type: String,
    #[serde(default)]
    nullable: bool,
}

/// Loads table schemas from JSON `--schema` files and inline `--table` specs into a
/// deterministic `BTreeMap`. All string types normalize to Arrow `Utf8View`.
pub fn load_table_schemas(
    schema_files: &[PathBuf],
    inline_tables: &[String],
) -> Result<BTreeMap<String, SchemaRef>, String> {
    let mut tables = BTreeMap::new();

    for path in schema_files {
        let raw = fs::read_to_string(path)
            .map_err(|e| format!("failed to read schema file '{}': {e}", path.display()))?;
        let parsed: SchemaFile = serde_json::from_str(&raw)
            .map_err(|e| format!("invalid schema JSON in '{}': {e}", path.display()))?;
        for (table_name, cols) in parsed.tables {
            if cols.is_empty() {
                return Err(format!("schema table '{table_name}' must declare at least one column"));
            }
            let mut fields = Vec::with_capacity(cols.len());
            for col in cols {
                let dt = parse_data_type(&col.data_type)?;
                fields.push(Field::new(col.name, dt, col.nullable));
            }
            tables.insert(table_name, Arc::new(Schema::new(fields)));
        }
    }

    for spec in inline_tables {
        let (table_name, cols_part) = spec.split_once(':').ok_or_else(|| {
            format!("invalid --table spec '{spec}' (expected <table_name>:<col:type,...>)")
        })?;
        let table_name = table_name.trim();
        if table_name.is_empty() || cols_part.trim().is_empty() {
            return Err(format!(
                "invalid --table spec '{spec}' (expected non-empty table name and columns)"
            ));
        }
        let mut fields = Vec::new();
        for col_spec in cols_part.split(',') {
            let (col_name, ty_str) = col_spec.split_once(':').ok_or_else(|| {
                format!("invalid column spec '{col_spec}' in --table '{spec}' (expected col:type)")
            })?;
            let col_name = col_name.trim();
            if col_name.is_empty() {
                return Err(format!("empty column name in --table '{spec}'"));
            }
            let dt = parse_data_type(ty_str.trim())?;
            fields.push(Field::new(col_name, dt, false));
        }
        tables.insert(table_name.to_string(), Arc::new(Schema::new(fields)));
    }

    Ok(tables)
}

fn parse_data_type(raw: &str) -> Result<DataType, String> {
    match raw.to_ascii_lowercase().as_str() {
        "bool" | "boolean" => Ok(DataType::Boolean),
        "i32" | "int32" | "int" | "integer" => Ok(DataType::Int32),
        "i64" | "int64" | "bigint" => Ok(DataType::Int64),
        "f32" | "float32" | "float" => Ok(DataType::Float32),
        "f64" | "float64" | "double" => Ok(DataType::Float64),
        "utf8" | "utf8view" | "string" | "text" => Ok(DataType::Utf8View),
        other => Err(format!(
            "unsupported column data_type '{other}' (expected bool|i32|i64|f32|f64|utf8|utf8view)"
        )),
    }
}

/// Resolves `--sql <SQL_OR_PATH>`: reads file contents if `raw` points to an existing regular file,
/// rejects non-file existing paths and missing `.sql` paths, otherwise returns `raw` as inline SQL.
pub fn resolve_sql_text(raw: &str) -> Result<String, String> {
    let path = Path::new(raw);
    if path.exists() {
        if !path.is_file() {
            return Err(format!("SQL path '{}' is not a regular file", path.display()));
        }
        return fs::read_to_string(path)
            .map_err(|e| format!("failed to read SQL file '{}': {e}", path.display()));
    }
    if raw.trim().to_ascii_lowercase().ends_with(".sql") {
        return Err(format!("SQL file not found: '{}'", path.display()));
    }
    Ok(raw.to_string())
}
