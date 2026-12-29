//! M5 Wave C Live Doctor Dispatch (`deltaring-connectors::doctor_m5`).

use deltaring_connector::{DoctorCheck, JobSpec, SinkConfig, SourceConfig};

macro_rules! doctor_arm {
    ($cfg:expr, $checks:expr, [$( ($feat:literal, $pat:path, $c:ident => $call:expr, $key:literal) ),* $(,)?]) => {
        match $cfg {
            $(
                #[cfg(feature = $feat)]
                $pat($c) => $call,
                #[cfg(not(feature = $feat))]
                $pat(_) => $checks.push(DoctorCheck::fail(
                    $key,
                    concat!("feature '", $feat, "' is disabled in this build"),
                    None,
                )),
            )*
            _ => {}
        }
    };
}

#[allow(unused_variables)]
pub(crate) fn check_m5_source(
    spec: &JobSpec,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    doctor_arm!(&spec.source, checks, [
        ("cloud_dw", SourceConfig::BigQuery, c => crate::bigquery::doctor::check_bigquery_source(c, checks, scrub), "source.bigquery.feature"),
        ("cloud_dw", SourceConfig::Snowflake, c => crate::snowflake::doctor::check_snowflake_source(c, checks, scrub), "source.snowflake.feature"),
    ]);
}

#[allow(unused_variables)]
pub(crate) fn check_m5_sink(
    spec: &JobSpec,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    doctor_arm!(&spec.sink, checks, [
        ("cloud_dw", SinkConfig::BigQuery, c => crate::bigquery::doctor::check_bigquery_sink(c, checks, scrub), "sink.bigquery.feature"),
        ("cloud_dw", SinkConfig::Snowflake, c => crate::snowflake::doctor::check_snowflake_sink(c, checks, scrub), "sink.snowflake.feature"),
        ("http_sink", SinkConfig::Http, c => crate::http_sink::doctor::check_http_sink(c, checks, scrub), "sink.http.feature"),
    ]);
}
