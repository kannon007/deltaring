//! Live Doctor Preflight Probes for NATS JetStream Endpoints (`nats::doctor`).
//!
//! Verifies TCP/TLS `INFO` + `CONNECT` + `PING/PONG`, JetStream availability,
//! `$JS.API.STREAM.INFO.<stream>`, and durable pull consumer configuration with secret scrubbing.

#![forbid(unsafe_code)]

use deltaring_connector::{DoctorCheck, NatsSinkConfig, NatsSourceConfig};

use super::jetstream::JetStreamClient;
use super::wire::NatsConnectOptions;

pub fn check_nats_source(
    cfg: &NatsSourceConfig,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    let mut js = match connect_and_ping("source.nats", &NatsConnectOptions::from_source(cfg), checks, scrub) {
        Some(c) => c,
        None => return,
    };
    match js.stream_info(&cfg.stream) {
        Ok(si) => checks.push(DoctorCheck::pass(
            "source.nats.stream",
            scrub(format!(
                "stream '{}' accessible (messages={}, first_seq={}, last_seq={}, subjects={:?})",
                si.name, si.messages, si.first_seq, si.last_seq, si.subjects
            )),
        )),
        Err(e) => {
            checks.push(DoctorCheck::fail(
                "source.nats.stream",
                scrub(e.to_string()),
                Some(format!("nats stream add {} --subjects '{}'", cfg.stream, cfg.subject)),
            ));
            return;
        }
    }
    match js.consumer_info(&cfg.stream, &cfg.durable_consumer) {
        Ok(Some(ci)) => {
            if let Some(ref deliver) = ci.deliver_subject {
                checks.push(DoctorCheck::fail(
                    "source.nats.consumer",
                    scrub(format!(
                        "consumer '{}' is push-based (deliver_subject='{deliver}'); durable pull consumer required",
                        cfg.durable_consumer
                    )),
                    Some(format!("nats consumer add {} {} --pull --ack explicit", cfg.stream, cfg.durable_consumer)),
                ));
            } else if !ci.ack_policy.is_empty() && !ci.ack_policy.eq_ignore_ascii_case("explicit") {
                checks.push(DoctorCheck::warn(
                    "source.nats.consumer",
                    scrub(format!(
                        "durable pull consumer '{}' has ack_policy='{}' (expected 'explicit')",
                        ci.name, ci.ack_policy
                    )),
                    None,
                ));
            } else {
                checks.push(DoctorCheck::pass(
                    "source.nats.consumer",
                    scrub(format!(
                        "durable pull consumer '{}' ready (ack_policy={}, ack_floor_seq={}, num_pending={})",
                        ci.name, ci.ack_policy, ci.ack_floor_stream_seq, ci.num_pending
                    )),
                ));
            }
        }
        Ok(None) => checks.push(DoctorCheck::warn(
            "source.nats.consumer",
            scrub(format!(
                "durable consumer '{}' not found on stream '{}' (will be auto-created on startup)",
                cfg.durable_consumer, cfg.stream
            )),
            Some(format!(
                "nats consumer add {} {} --pull --ack explicit --filter '{}'",
                cfg.stream, cfg.durable_consumer, cfg.subject
            )),
        )),
        Err(e) => checks.push(DoctorCheck::fail("source.nats.consumer", scrub(e.to_string()), None)),
    }
}

pub fn check_nats_sink(
    cfg: &NatsSinkConfig,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    let mut js = match connect_and_ping("sink.nats", &NatsConnectOptions::from_sink(cfg), checks, scrub) {
        Some(c) => c,
        None => return,
    };
    match cfg.stream.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        Some(stream) => match js.stream_info(stream) {
            Ok(si) => checks.push(DoctorCheck::pass(
                "sink.nats.stream",
                scrub(format!(
                    "sink stream '{}' accessible (messages={}, last_seq={}, subjects={:?})",
                    si.name, si.messages, si.last_seq, si.subjects
                )),
            )),
            Err(e) => checks.push(DoctorCheck::fail(
                "sink.nats.stream",
                scrub(e.to_string()),
                Some(format!("nats stream add {stream} --subjects '{}'", cfg.subject)),
            )),
        },
        None => checks.push(DoctorCheck::pass(
            "sink.nats.stream",
            scrub(format!(
                "no explicit sink stream configured; JetStream PubAck will validate subject '{}'",
                cfg.subject
            )),
        )),
    }
}

fn connect_and_ping(
    prefix: &str,
    opts: &NatsConnectOptions,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) -> Option<JetStreamClient> {
    let mut js = match JetStreamClient::connect(opts) {
        Ok(c) => c,
        Err(e) => {
            checks.push(DoctorCheck::fail(format!("{prefix}.connect"), scrub(e.to_string()), None));
            return None;
        }
    };
    if let Err(e) = js.ping() {
        checks.push(DoctorCheck::fail(format!("{prefix}.connect"), scrub(e.to_string()), None));
        return None;
    }
    let info = js.server_info().clone();
    checks.push(DoctorCheck::pass(
        format!("{prefix}.connect"),
        scrub(format!(
            "connected to NATS '{}' (version={}, tls={}, jetstream={})",
            info.server_name, info.version, js.is_tls(), info.jetstream
        )),
    ));
    if !info.jetstream {
        checks.push(DoctorCheck::fail(
            format!("{prefix}.jetstream"),
            "NATS server INFO reports jetstream=false",
            Some("Start nats-server with -js / jetstream enabled".into()),
        ));
        return None;
    }
    Some(js)
}
