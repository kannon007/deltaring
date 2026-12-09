//! Zero-dependency deterministic CLI argument parser & table schema loader for `deltaring-cli`.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, SchemaRef};
use serde::Deserialize;

pub const USAGE: &str = "\
deltaring — DeltaRing topology compiler, inspector & Rust eject toolchain

USAGE:
  deltaring compile (--sql <SQL_OR_PATH> (--schema <FILE.json> | --table <name>:<col:type,...>)... | --spec <SPEC.json>) -o <OUT.pb> [--pipeline-id <u32>] [--name <STR>] [--schema-version <u32>]
  deltaring inspect <PLAN.pb> [--json]
  deltaring eject (--plan <PLAN.pb> | --sql <SQL_OR_PATH> (--schema <FILE.json> | --table <name>:<col:type,...>)... | --spec <SPEC.json>) [-o <OUT.rs>] [--pipeline-id <u32>] [--name <STR>] [--schema-version <u32>]
  deltaring validate-wasm <FILE.wasm|.wat> [--max-memory-mb <u32>] [--json]
  deltaring --help | --version";

#[derive(Debug)]
pub enum Command {
    Compile(CompileArgs),
    Inspect(InspectArgs),
    Eject(EjectArgs),
    ValidateWasm(ValidateWasmArgs),
    Help,
    Version,
}

#[derive(Debug)]
pub enum PipelineInput {
    Sql(String),
    Spec(PathBuf),
}

#[derive(Debug)]
pub enum EjectSource {
    Plan(PathBuf),
    Sql(String),
    Spec(PathBuf),
}

#[derive(Debug)]
pub struct CompileArgs {
    pub input: PipelineInput,
    pub schemas: Vec<PathBuf>,
    pub inline_tables: Vec<String>,
    pub output: PathBuf,
    pub pipeline_id: Option<u32>,
    pub name: Option<String>,
    pub schema_version: Option<u32>,
}

#[derive(Debug)]
pub struct InspectArgs {
    pub plan: PathBuf,
    pub json: bool,
}

#[derive(Debug)]
pub struct ValidateWasmArgs {
    pub file: PathBuf,
    pub max_memory_mb: u32,
    pub json: bool,
}

#[derive(Debug)]
pub struct EjectArgs {
    pub source: EjectSource,
    pub schemas: Vec<PathBuf>,
    pub inline_tables: Vec<String>,
    pub output: Option<PathBuf>,
    pub pipeline_id: Option<u32>,
    pub name: Option<String>,
    pub schema_version: Option<u32>,
}

pub fn parse_args<I>(args: I) -> Result<Command, String>
where
    I: IntoIterator<Item = String>,
{
    let mut iter = args.into_iter();
    let Some(subcmd) = iter.next() else {
        return Ok(Command::Help);
    };

    match subcmd.as_str() {
        "-h" | "--help" | "help" => Ok(Command::Help),
        "-V" | "--version" | "version" => Ok(Command::Version),
        "compile" => parse_compile(iter),
        "inspect" => parse_inspect(iter),
        "eject" => parse_eject(iter),
        "validate-wasm" => parse_validate_wasm(iter),
        other => Err(format!("unknown subcommand '{other}'\n\n{USAGE}")),
    }
}

fn next_val(iter: &mut impl Iterator<Item = String>, flag: &str) -> Result<String, String> {
    iter.next().ok_or_else(|| format!("missing value for {flag}"))
}

fn next_flag_val(iter: &mut impl Iterator<Item = String>, flag: &str) -> Result<String, String> {
    let val = next_val(iter, flag)?;
    if val.is_empty() || val.starts_with('-') {
        return Err(format!("missing or invalid value for {flag}: '{val}'"));
    }
    Ok(val)
}

fn next_name_val(iter: &mut impl Iterator<Item = String>) -> Result<String, String> {
    let val = next_flag_val(iter, "--name")?;
    if val.trim().is_empty() {
        return Err("`--name` cannot be empty or whitespace-only".to_string());
    }
    Ok(val)
}

fn parse_u32_flag(iter: &mut impl Iterator<Item = String>, flag: &str) -> Result<u32, String> {
    let raw = next_val(iter, flag)?;
    raw.parse::<u32>().map_err(|_| format!("invalid u32 for {flag}: '{raw}'"))
}

fn parse_compile(mut iter: impl Iterator<Item = String>) -> Result<Command, String> {
    let (mut sql, mut spec, mut output) = (None, None, None);
    let (mut schemas, mut inline_tables) = (Vec::new(), Vec::new());
    let (mut pipeline_id, mut name, mut schema_version) = (None, None, None);

    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--sql" => sql = Some(next_val(&mut iter, "--sql")?),
            "--spec" => spec = Some(PathBuf::from(next_flag_val(&mut iter, "--spec")?)),
            "--schema" => schemas.push(PathBuf::from(next_flag_val(&mut iter, "--schema")?)),
            "--table" => inline_tables.push(next_flag_val(&mut iter, "--table")?),
            "-o" | "--output" => output = Some(PathBuf::from(next_flag_val(&mut iter, "-o")?)),
            "--pipeline-id" => pipeline_id = Some(parse_u32_flag(&mut iter, "--pipeline-id")?),
            "--name" => name = Some(next_name_val(&mut iter)?),
            "--schema-version" => schema_version = Some(parse_u32_flag(&mut iter, "--schema-version")?),
            "-h" | "--help" => return Ok(Command::Help),
            other => return Err(format!("unexpected argument for `compile`: '{other}'")),
        }
    }

    let input = match (sql, spec) {
        (Some(s), None) => {
            if schemas.is_empty() && inline_tables.is_empty() {
                return Err("`compile --sql` requires at least one `--schema <file.json>` or `--table <name>:<col:type,...>`".into());
            }
            PipelineInput::Sql(s)
        }
        (None, Some(p)) => {
            if !schemas.is_empty() || !inline_tables.is_empty() {
                return Err("`compile --spec` cannot be combined with `--schema` or `--table`".into());
            }
            PipelineInput::Spec(p)
        }
        (Some(_), Some(_)) => return Err("`compile` accepts either `--sql` or `--spec`, not both".into()),
        (None, None) => return Err("`compile` requires either `--sql <SQL_OR_PATH>` or `--spec <SPEC.json>`".into()),
    };

    let output = output.ok_or_else(|| "`compile` requires `-o <OUT.pb>`".to_string())?;
    Ok(Command::Compile(CompileArgs { input, schemas, inline_tables, output, pipeline_id, name, schema_version }))
}

fn parse_inspect(mut iter: impl Iterator<Item = String>) -> Result<Command, String> {
    let (mut plan, mut json) = (None, false);
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--json" => json = true,
            "--plan" => plan = Some(PathBuf::from(next_flag_val(&mut iter, "--plan")?)),
            "-h" | "--help" => return Ok(Command::Help),
            other if other.starts_with('-') => return Err(format!("unexpected flag for `inspect`: '{other}'")),
            positional => {
                if plan.is_some() {
                    return Err(format!("unexpected extra argument for `inspect`: '{positional}'"));
                }
                plan = Some(PathBuf::from(positional));
            }
        }
    }
    let plan = plan.ok_or_else(|| "`inspect` requires `<PLAN.pb>`".to_string())?;
    Ok(Command::Inspect(InspectArgs { plan, json }))
}

fn parse_validate_wasm(mut iter: impl Iterator<Item = String>) -> Result<Command, String> {
    let (mut file, mut max_memory_mb, mut json) = (None, 64u32, false);
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--json" => json = true,
            "--max-memory-mb" => max_memory_mb = parse_u32_flag(&mut iter, "--max-memory-mb")?,
            "-h" | "--help" => return Ok(Command::Help),
            other if other.starts_with('-') => return Err(format!("unexpected flag for `validate-wasm`: '{other}'")),
            positional => {
                if file.is_some() {
                    return Err(format!("unexpected extra argument for `validate-wasm`: '{positional}'"));
                }
                file = Some(PathBuf::from(positional));
            }
        }
    }
    if max_memory_mb == 0 {
        return Err("`--max-memory-mb` must be at least 1".to_string());
    }
    let file = file.ok_or_else(|| "`validate-wasm` requires `<FILE.wasm|.wat>`".to_string())?;
    Ok(Command::ValidateWasm(ValidateWasmArgs { file, max_memory_mb, json }))
}

fn parse_eject(mut iter: impl Iterator<Item = String>) -> Result<Command, String> {
    let (mut plan, mut sql, mut spec, mut output) = (None, None, None, None);
    let (mut schemas, mut inline_tables) = (Vec::new(), Vec::new());
    let (mut pipeline_id, mut name, mut schema_version) = (None, None, None);

    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--plan" => plan = Some(PathBuf::from(next_flag_val(&mut iter, "--plan")?)),
            "--sql" => sql = Some(next_val(&mut iter, "--sql")?),
            "--spec" => spec = Some(PathBuf::from(next_flag_val(&mut iter, "--spec")?)),
            "--schema" => schemas.push(PathBuf::from(next_flag_val(&mut iter, "--schema")?)),
            "--table" => inline_tables.push(next_flag_val(&mut iter, "--table")?),
            "-o" | "--output" => output = Some(PathBuf::from(next_flag_val(&mut iter, "-o")?)),
            "--pipeline-id" => pipeline_id = Some(parse_u32_flag(&mut iter, "--pipeline-id")?),
            "--name" => name = Some(next_name_val(&mut iter)?),
            "--schema-version" => schema_version = Some(parse_u32_flag(&mut iter, "--schema-version")?),
            "-h" | "--help" => return Ok(Command::Help),
            other => return Err(format!("unexpected argument for `eject`: '{other}'")),
        }
    }

    let source = match (plan, sql, spec) {
        (Some(p), None, None) => {
            if !schemas.is_empty() || !inline_tables.is_empty() {
                return Err("`eject --plan` cannot be combined with `--schema` or `--table`".into());
            }
            EjectSource::Plan(p)
        }
        (None, Some(s), None) => {
            if schemas.is_empty() && inline_tables.is_empty() {
                return Err("`eject --sql` requires at least one `--schema <file.json>` or `--table <name>:<col:type,...>`".into());
            }
            EjectSource::Sql(s)
        }
        (None, None, Some(p)) => {
            if !schemas.is_empty() || !inline_tables.is_empty() {
                return Err("`eject --spec` cannot be combined with `--schema` or `--table`".into());
            }
            EjectSource::Spec(p)
        }
        (None, None, None) => return Err("`eject` requires one of `--plan <PLAN.pb>`, `--sql <SQL_OR_PATH>`, or `--spec <SPEC.json>`".into()),
        _ => return Err("`eject` accepts only one of `--plan`, `--sql`, or `--spec`".into()),
    };

    Ok(Command::Eject(EjectArgs { source, schemas, inline_tables, output, pipeline_id, name, schema_version }))
}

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
