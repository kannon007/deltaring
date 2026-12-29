//! M4 Wave B Live Doctor Dispatch (`deltaring-connectors::doctor_m4`).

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
pub(crate) fn check_m4_source(
    spec: &JobSpec,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    doctor_arm!(&spec.source, checks, [
        ("search", SourceConfig::Elasticsearch, c => crate::search::doctor::check_search_source(c, checks, scrub), "source.elasticsearch.feature"),
        ("redis", SourceConfig::Redis, c => crate::redis::doctor::check_redis_source(spec, c, checks, scrub), "source.redis.feature"),
        ("nats", SourceConfig::Nats, c => crate::nats::doctor::check_nats_source(c, checks, scrub), "source.nats.feature"),
    ]);
}

#[allow(unused_variables)]
pub(crate) fn check_m4_sink(
    spec: &JobSpec,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    doctor_arm!(&spec.sink, checks, [
        ("search", SinkConfig::Elasticsearch, c => crate::search::doctor::check_search_sink(c, checks, scrub), "sink.elasticsearch.feature"),
        ("redis", SinkConfig::Redis, c => crate::redis::doctor::check_redis_sink(c, checks, scrub), "sink.redis.feature"),
        ("nats", SinkConfig::Nats, c => crate::nats::doctor::check_nats_sink(c, checks, scrub), "sink.nats.feature"),
    ]);
}
