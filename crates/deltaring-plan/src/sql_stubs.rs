//! Compile-time `ContextProvider` and lightweight stub UDF/UDAF/UDWF definitions for `SqlCompiler`.
//!
//! Strictly `#![forbid(unsafe_code)]`, compile-time only (zero DataFusion `ExecutionPlan` runtime).

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_schema::{DataType, Field, FieldRef, TimeUnit};
use datafusion_common::config::ConfigOptions;
use datafusion_common::{DataFusionError, ScalarValue, TableReference};
use datafusion_expr::function::{AccumulatorArgs, PartitionEvaluatorArgs, WindowUDFFieldArgs};
use datafusion_expr::logical_plan::builder::LogicalTableSource;
use datafusion_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, ColumnarValue, Expr as DfExpr, HigherOrderUDF,
    PartitionEvaluator, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TableSource,
    TypeSignature, Volatility, WindowUDF, WindowUDFImpl,
};
use datafusion_sql::planner::ContextProvider;

use crate::error::PlanError;

#[derive(Debug, PartialEq, Eq, Hash)]
struct StubScalarUdf {
    name: String,
    ret_type: DataType,
    sig: Signature,
}

impl StubScalarUdf {
    fn into_udf(name: &str, ret_type: DataType) -> Arc<ScalarUDF> {
        let sig = if matches!(name, "tumble_start" | "tumble_end" | "hop_start" | "hop_end") {
            Signature::one_of(
                vec![TypeSignature::Nullary, TypeSignature::VariadicAny],
                Volatility::Immutable,
            )
        } else {
            Signature::variadic_any(Volatility::Immutable)
        };
        Arc::new(ScalarUDF::from(Self {
            name: name.to_string(),
            ret_type,
            sig,
        }))
    }
}

impl ScalarUDFImpl for StubScalarUdf {
    fn name(&self) -> &str { &self.name }
    fn signature(&self) -> &Signature { &self.sig }
    fn return_type(&self, arg_types: &[DataType]) -> datafusion_common::Result<DataType> {
        if self.name == "coalesce" && !arg_types.is_empty() {
            return Ok(crate::expr_coerce::common_branch_supertype(arg_types.iter()));
        }
        if self.name == "abs" || self.name == "round" || self.name == "floor" || self.name == "ceil" {
            if let Some(first) = arg_types.first() {
                return Ok(first.clone());
            }
        }
        if self.name == "struct_field" || self.name == "get_field" {
            return Ok(DataType::Utf8View);
        }
        if self.name == "list_element" || self.name == "array_element" {
            if let Some(DataType::List(f) | DataType::LargeList(f)) = arg_types.first() {
                return Ok(f.data_type().clone());
            }
        }
        Ok(self.ret_type.clone())
    }
    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> datafusion_common::Result<ColumnarValue> {
        Err(DataFusionError::NotImplemented("compile-time scalar UDF stub".into()))
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct StubAggregateUdf {
    name: String,
    ret_type: DataType,
    sig: Signature,
}

impl StubAggregateUdf {
    fn into_udf(name: &str, ret_type: DataType) -> Arc<AggregateUDF> {
        Arc::new(AggregateUDF::from(Self {
            name: name.to_string(),
            ret_type,
            sig: Signature::variadic_any(Volatility::Immutable),
        }))
    }
}

impl AggregateUDFImpl for StubAggregateUdf {
    fn name(&self) -> &str { &self.name }
    fn signature(&self) -> &Signature { &self.sig }
    fn return_type(&self, _args: &[DataType]) -> datafusion_common::Result<DataType> {
        Ok(self.ret_type.clone())
    }
    fn accumulator(&self, _args: AccumulatorArgs<'_>) -> datafusion_common::Result<Box<dyn Accumulator>> {
        Err(DataFusionError::NotImplemented("compile-time aggregate UDF stub".into()))
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct StubWindowUdf {
    name: String,
    sig: Signature,
}

impl StubWindowUdf {
    fn into_udf(name: &str) -> Arc<WindowUDF> {
        Arc::new(WindowUDF::from(Self {
            name: name.to_string(),
            sig: Signature::nullary(Volatility::Immutable),
        }))
    }
}

impl WindowUDFImpl for StubWindowUdf {
    fn name(&self) -> &str { &self.name }
    fn signature(&self) -> &Signature { &self.sig }
    fn partition_evaluator(&self, _args: PartitionEvaluatorArgs<'_>) -> datafusion_common::Result<Box<dyn PartitionEvaluator>> {
        Err(DataFusionError::NotImplemented("compile-time window UDF stub".into()))
    }
    fn field(&self, field_args: WindowUDFFieldArgs<'_>) -> datafusion_common::Result<FieldRef> {
        Ok(Arc::new(Field::new(field_args.name(), DataType::Int64, false)))
    }
}

/// Compile-time DataFusion [`ContextProvider`] backed by deterministic `BTreeMap` registries.
pub(crate) struct InMemoryContextProvider<'a> {
    tables: &'a BTreeMap<String, arrow_schema::SchemaRef>,
    options: ConfigOptions,
    scalars: BTreeMap<String, Arc<ScalarUDF>>,
    aggregates: BTreeMap<String, Arc<AggregateUDF>>,
    windows: BTreeMap<String, Arc<WindowUDF>>,
}

impl<'a> InMemoryContextProvider<'a> {
    pub(crate) fn new(tables: &'a BTreeMap<String, arrow_schema::SchemaRef>) -> Self {
        let mut scalars = BTreeMap::new();
        let ts_us = DataType::Timestamp(TimeUnit::Microsecond, None);
        for (n, dt) in [
            ("tumble", DataType::Int64),
            ("hop", DataType::Int64),
            ("tumble_start", DataType::Int64),
            ("tumble_end", DataType::Int64),
            ("hop_start", DataType::Int64),
            ("hop_end", DataType::Int64),
            ("date_trunc", ts_us.clone()),
            ("date_part", DataType::Int64),
            ("extract", DataType::Int64),
            ("date_add", ts_us.clone()),
            ("date_diff", DataType::Int64),
            ("datediff", DataType::Int64),
            ("to_timestamp", ts_us),
            ("to_date", DataType::Date32),
            ("lower", DataType::Utf8View),
            ("upper", DataType::Utf8View),
            ("trim", DataType::Utf8View),
            ("btrim", DataType::Utf8View),
            ("ltrim", DataType::Utf8View),
            ("rtrim", DataType::Utf8View),
            ("char_length", DataType::Int64),
            ("character_length", DataType::Int64),
            ("length", DataType::Int64),
            ("concat", DataType::Utf8View),
            ("substring", DataType::Utf8View),
            ("substr", DataType::Utf8View),
            ("replace", DataType::Utf8View),
            ("split_part", DataType::Utf8View),
            ("starts_with", DataType::Boolean),
            ("ends_with", DataType::Boolean),
            ("contains", DataType::Boolean),
            ("regexp_like", DataType::Boolean),
            ("regexp_match", DataType::Boolean),
            ("regexp_replace", DataType::Utf8View),
            ("regexp_extract", DataType::Utf8View),
            ("abs", DataType::Float64),
            ("round", DataType::Float64),
            ("floor", DataType::Float64),
            ("ceil", DataType::Float64),
            ("ceiling", DataType::Float64),
            ("coalesce", DataType::Utf8View),
            ("struct_field", DataType::Utf8View),
            ("get_field", DataType::Utf8View),
            ("list_element", DataType::Utf8View),
            ("array_element", DataType::Utf8View),
            ("list_length", DataType::Int64),
            ("array_length", DataType::Int64),
            ("list_contains", DataType::Boolean),
            ("array_contains", DataType::Boolean),
            ("json_get", DataType::Utf8View),
            ("json_extract", DataType::Utf8View),
        ] {
            scalars.insert(n.to_string(), StubScalarUdf::into_udf(n, dt));
        }

        let mut aggregates = BTreeMap::new();
        for (n, dt) in [
            ("sum", DataType::Float64),
            ("count", DataType::Int64),
            ("min", DataType::Float64),
            ("max", DataType::Float64),
            ("avg", DataType::Float64),
        ] {
            aggregates.insert(n.to_string(), StubAggregateUdf::into_udf(n, dt));
        }

        let mut windows = BTreeMap::new();
        windows.insert("row_number".to_string(), StubWindowUdf::into_udf("row_number"));

        Self { tables, options: ConfigOptions::default(), scalars, aggregates, windows }
    }
}

impl ContextProvider for InMemoryContextProvider<'_> {
    fn get_table_source(&self, name: TableReference) -> datafusion_common::Result<Arc<dyn TableSource>> {
        let table_name = name.table();
        let schema = self
            .tables
            .get(table_name)
            .or_else(|| self.tables.iter().find(|(k, _)| k.eq_ignore_ascii_case(table_name)).map(|(_, v)| v))
            .ok_or_else(|| DataFusionError::Plan(format!("table '{table_name}' is not registered")))?;
        Ok(Arc::new(LogicalTableSource::new(Arc::clone(schema))))
    }

    fn get_function_meta(&self, name: &str) -> Option<Arc<ScalarUDF>> {
        self.scalars.get(&name.to_ascii_lowercase()).cloned()
    }
    fn get_aggregate_meta(&self, name: &str) -> Option<Arc<AggregateUDF>> {
        self.aggregates.get(&name.to_ascii_lowercase()).cloned()
    }
    fn get_window_meta(&self, name: &str) -> Option<Arc<WindowUDF>> {
        self.windows.get(&name.to_ascii_lowercase()).cloned()
    }
    fn get_higher_order_meta(&self, _name: &str) -> Option<Arc<HigherOrderUDF>> { None }
    fn get_variable_type(&self, _variable_names: &[String]) -> Option<DataType> { None }
    fn options(&self) -> &ConfigOptions { &self.options }
    fn udf_names(&self) -> Vec<String> { self.scalars.keys().cloned().collect() }
    fn udaf_names(&self) -> Vec<String> { self.aggregates.keys().cloned().collect() }
    fn udwf_names(&self) -> Vec<String> { self.windows.keys().cloned().collect() }
    fn higher_order_function_names(&self) -> Vec<String> { Vec::new() }
}

fn interval_nanos_to_ticks(total_ns: i128, ts_data_type: &DataType) -> Result<i64, PlanError> {
    let DataType::Timestamp(unit, _) = ts_data_type else {
        return Err(PlanError::SqlCompile(format!(
            "INTERVAL window duration requires a Timestamp column, got {ts_data_type:?}; use an integer tick literal for unitless columns"
        )));
    };
    let divisor: i128 = match unit {
        TimeUnit::Second => 1_000_000_000,
        TimeUnit::Millisecond => 1_000_000,
        TimeUnit::Microsecond => 1_000,
        TimeUnit::Nanosecond => 1,
    };
    if total_ns % divisor != 0 {
        return Err(PlanError::SqlCompile(format!(
            "INTERVAL duration ({total_ns} ns) cannot be represented without sub-unit truncation in Timestamp({unit:?}) ticks"
        )));
    }
    i64::try_from(total_ns / divisor).map_err(|_| {
        PlanError::SqlCompile(format!(
            "INTERVAL window duration overflows i64 ticks for Timestamp({unit:?})"
        ))
    })
}

/// Converts a DataFusion integer or `INTERVAL` literal expression into event-time ticks matching `ts_data_type`.
pub(crate) fn extract_duration_literal(
    expr: &DfExpr,
    ts_data_type: &DataType,
) -> Result<i64, PlanError> {
    const NANOS_PER_DAY: i128 = 86_400_000_000_000;
    const NANOS_PER_MS: i128 = 1_000_000;
    match expr {
        DfExpr::Literal(ScalarValue::Int64(Some(v)), _) => Ok(*v),
        DfExpr::Literal(ScalarValue::Int32(Some(v)), _) => Ok(i64::from(*v)),
        DfExpr::Literal(ScalarValue::UInt64(Some(v)), _) => i64::try_from(*v)
            .map_err(|_| PlanError::SqlCompile("window duration overflows i64".into())),
        DfExpr::Literal(ScalarValue::IntervalYearMonth(Some(_)), _) => Err(PlanError::SqlCompile(
            "variable-length year/month intervals are unsupported in event-time windows".into(),
        )),
        DfExpr::Literal(ScalarValue::IntervalDayTime(Some(iv)), _) => {
            let total_ns = i128::from(iv.days) * NANOS_PER_DAY
                + i128::from(iv.milliseconds) * NANOS_PER_MS;
            interval_nanos_to_ticks(total_ns, ts_data_type)
        }
        DfExpr::Literal(ScalarValue::IntervalMonthDayNano(Some(iv)), _) => {
            if iv.months != 0 {
                return Err(PlanError::SqlCompile(
                    "variable-length month intervals are unsupported in event-time windows".into(),
                ));
            }
            let total_ns = i128::from(iv.days) * NANOS_PER_DAY + i128::from(iv.nanoseconds);
            interval_nanos_to_ticks(total_ns, ts_data_type)
        }
        DfExpr::Cast(c) => extract_duration_literal(&c.expr, ts_data_type),
        DfExpr::TryCast(c) => extract_duration_literal(&c.expr, ts_data_type),
        other => Err(PlanError::SqlCompile(format!(
            "expected integer or INTERVAL window duration, got {other}"
        ))),
    }
}
