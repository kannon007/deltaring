//! M4 Wave B Live Doctor Dispatch (`deltaring-connectors::doctor_m4`).

use deltaring_connector::{DoctorCheck, JobSpec, SinkConfig, SourceConfig};

#[allow(unused_variables)]
pub(crate) fn check_m4_source(
    spec: &JobSpec,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    match &spec.source {
        #[cfg(feature = "search")]
        SourceConfig::Elasticsearch(c) => crate::search::doctor::check_search_source(c, checks, scrub),
        #[cfg(not(feature = "search"))]
        SourceConfig::Elasticsearch(_) => checks.push(DoctorCheck::fail(
            "source.elasticsearch.feature",
            "feature 'search' is disabled in this build",
            None,
        )),

        #[cfg(feature = "redis")]
        SourceConfig::Redis(c) => crate::redis::doctor::check_redis_source(spec, c, checks, scrub),
        #[cfg(not(feature = "redis"))]
        SourceConfig::Redis(_) => checks.push(DoctorCheck::fail(
            "source.redis.feature",
            "feature 'redis' is disabled in this build",
            None,
        )),

        #[cfg(feature = "nats")]
        SourceConfig::Nats(c) => crate::nats::doctor::check_nats_source(c, checks, scrub),
        #[cfg(not(feature = "nats"))]
        SourceConfig::Nats(_) => checks.push(DoctorCheck::fail(
            "source.nats.feature",
            "feature 'nats' is disabled in this build",
            None,
        )),

        _ => {}
    }
}

#[allow(unused_variables)]
pub(crate) fn check_m4_sink(
    spec: &JobSpec,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    match &spec.sink {
        #[cfg(feature = "search")]
        SinkConfig::Elasticsearch(c) => crate::search::doctor::check_search_sink(c, checks, scrub),
        #[cfg(not(feature = "search"))]
        SinkConfig::Elasticsearch(_) => checks.push(DoctorCheck::fail(
            "sink.elasticsearch.feature",
            "feature 'search' is disabled in this build",
            None,
        )),

        #[cfg(feature = "redis")]
        SinkConfig::Redis(c) => crate::redis::doctor::check_redis_sink(c, checks, scrub),
        #[cfg(not(feature = "redis"))]
        SinkConfig::Redis(_) => checks.push(DoctorCheck::fail(
            "sink.redis.feature",
            "feature 'redis' is disabled in this build",
            None,
        )),

        #[cfg(feature = "nats")]
        SinkConfig::Nats(c) => crate::nats::doctor::check_nats_sink(c, checks, scrub),
        #[cfg(not(feature = "nats"))]
        SinkConfig::Nats(_) => checks.push(DoctorCheck::fail(
            "sink.nats.feature",
            "feature 'nats' is disabled in this build",
            None,
        )),

        _ => {}
    }
}
