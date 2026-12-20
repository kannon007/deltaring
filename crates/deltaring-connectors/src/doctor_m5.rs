//! M5 Wave C Live Doctor Dispatch (`deltaring-connectors::doctor_m5`).

use deltaring_connector::{DoctorCheck, JobSpec, SinkConfig, SourceConfig};

#[allow(unused_variables)]
pub(crate) fn check_m5_source(
    spec: &JobSpec,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    match &spec.source {
        #[cfg(feature = "cloud_dw")]
        SourceConfig::BigQuery(c) => crate::bigquery::doctor::check_bigquery_source(c, checks, scrub),
        #[cfg(not(feature = "cloud_dw"))]
        SourceConfig::BigQuery(_) => checks.push(DoctorCheck::fail(
            "source.bigquery.feature",
            "feature 'cloud_dw' is disabled in this build",
            None,
        )),

        #[cfg(feature = "cloud_dw")]
        SourceConfig::Snowflake(c) => crate::snowflake::doctor::check_snowflake_source(c, checks, scrub),
        #[cfg(not(feature = "cloud_dw"))]
        SourceConfig::Snowflake(_) => checks.push(DoctorCheck::fail(
            "source.snowflake.feature",
            "feature 'cloud_dw' is disabled in this build",
            None,
        )),

        _ => {}
    }
}

#[allow(unused_variables)]
pub(crate) fn check_m5_sink(
    spec: &JobSpec,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    match &spec.sink {
        #[cfg(feature = "cloud_dw")]
        SinkConfig::BigQuery(c) => crate::bigquery::doctor::check_bigquery_sink(c, checks, scrub),
        #[cfg(not(feature = "cloud_dw"))]
        SinkConfig::BigQuery(_) => checks.push(DoctorCheck::fail(
            "sink.bigquery.feature",
            "feature 'cloud_dw' is disabled in this build",
            None,
        )),

        #[cfg(feature = "cloud_dw")]
        SinkConfig::Snowflake(c) => crate::snowflake::doctor::check_snowflake_sink(c, checks, scrub),
        #[cfg(not(feature = "cloud_dw"))]
        SinkConfig::Snowflake(_) => checks.push(DoctorCheck::fail(
            "sink.snowflake.feature",
            "feature 'cloud_dw' is disabled in this build",
            None,
        )),

        #[cfg(feature = "http_sink")]
        SinkConfig::Http(c) => crate::http_sink::doctor::check_http_sink(c, checks, scrub),
        #[cfg(not(feature = "http_sink"))]
        SinkConfig::Http(_) => checks.push(DoctorCheck::fail(
            "sink.http.feature",
            "feature 'http_sink' is disabled in this build",
            None,
        )),

        _ => {}
    }
}
