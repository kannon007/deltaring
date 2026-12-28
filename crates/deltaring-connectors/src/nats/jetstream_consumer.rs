//! NATS JetStream Pull Consumer Validation & Request Framing (`nats::jetstream_consumer`).
//!
//! Enforces fail-closed validation of pre-existing durable consumers (`ack_policy == "explicit"`,
//! `deliver_subject.is_none()`, exact `filter_subject` match) and clamps pull `expires_ns`
//! strictly within `io_timeout - 500ms` so server `408 Request Timeout` frames always arrive
//! before socket read timeouts.

#![forbid(unsafe_code)]

use std::time::Duration;

use deltaring_connector::ConnectorError;
use serde::{Deserialize, Serialize};

use super::jetstream::{check_js_err, ConsumerInfo, JsApiError};

#[derive(Deserialize)]
struct ConsumerInfoResp {
    #[serde(default)]
    stream_name: String,
    #[serde(default)]
    name: String,
    #[serde(default)]
    config: Option<ConsumerCfgWire>,
    #[serde(default)]
    delivered: Option<SeqPairWire>,
    #[serde(default)]
    ack_floor: Option<SeqPairWire>,
    #[serde(default)]
    num_pending: u64,
    #[serde(default)]
    error: Option<JsApiError>,
}

#[derive(Default, Deserialize)]
struct ConsumerCfgWire {
    #[serde(default)]
    durable_name: String,
    #[serde(default)]
    ack_policy: String,
    #[serde(default)]
    ack_wait: u64,
    #[serde(default)]
    deliver_subject: Option<String>,
    #[serde(default)]
    filter_subject: Option<String>,
    #[serde(default)]
    filter_subjects: Vec<String>,
}

#[derive(Default, Deserialize)]
struct SeqPairWire {
    #[serde(default)]
    stream_seq: u64,
    #[serde(default)]
    consumer_seq: u64,
}

#[derive(Serialize)]
struct ConsumerCreateReq<'a> {
    stream_name: &'a str,
    config: ConsumerCreateCfg<'a>,
}

#[derive(Serialize)]
struct ConsumerCreateCfg<'a> {
    durable_name: &'a str,
    ack_policy: &'static str,
    ack_wait: u64,
    filter_subject: &'a str,
    deliver_policy: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    opt_start_seq: Option<u64>,
}

#[derive(Serialize)]
struct EphemeralConsumerReq<'a> {
    stream_name: &'a str,
    config: EphemeralConsumerCfg<'a>,
}

#[derive(Serialize)]
struct EphemeralConsumerCfg<'a> {
    ack_policy: &'static str,
    filter_subject: &'a str,
    deliver_policy: &'static str,
    opt_start_seq: u64,
    inactive_threshold: u64,
}

#[derive(Serialize)]
struct PullNextReq {
    batch: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    expires: Option<u64>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    no_wait: bool,
}

/// Validates that a pre-existing JetStream durable consumer is strictly an explicit-ack pull
/// consumer matching `expected_filter_subject`.
pub fn validate_existing_pull_consumer(
    info: &ConsumerInfo,
    expected_filter_subject: &str,
) -> Result<(), ConnectorError> {
    if let Some(ref deliver) = info.deliver_subject {
        return Err(ConnectorError::PreflightRejected(format!(
            "NATS consumer '{}' on stream '{}' is push-based (deliver_subject='{deliver}'); durable pull consumer required",
            info.name, info.stream_name
        )));
    }
    if !info.ack_policy.eq_ignore_ascii_case("explicit") {
        return Err(ConnectorError::PreflightRejected(format!(
            "NATS consumer '{}' on stream '{}' has ack_policy='{}' (expected 'explicit')",
            info.name, info.stream_name, info.ack_policy
        )));
    }
    let subject_ok = info.filter_subjects.is_empty()
        && if expected_filter_subject == ">" {
            info.filter_subject.as_deref().unwrap_or(">") == ">"
        } else {
            info.filter_subject.as_deref() == Some(expected_filter_subject)
        };
    if !subject_ok {
        return Err(ConnectorError::PreflightRejected(format!(
            "NATS consumer '{}' on stream '{}' has filter_subject={:?}, filter_subjects={:?} (expected {:?})",
            info.name, info.stream_name, info.filter_subject, info.filter_subjects, expected_filter_subject
        )));
    }
    Ok(())
}

/// Clamps JetStream pull `expires` strictly to `<= max(io_timeout - 500ms, 100ms)` so the server's
/// `408 Request Timeout` status frame arrives before the client socket read times out.
pub fn clamp_pull_expires(requested: Duration, io_timeout: Duration) -> Duration {
    let max_expires = io_timeout
        .saturating_sub(Duration::from_millis(500))
        .max(Duration::from_millis(100));
    requested.min(max_expires).max(Duration::from_millis(1))
}

pub(super) fn encode_create_pull_consumer_req(
    stream: &str,
    durable: &str,
    filter_subject: &str,
    ack_wait_ms: u64,
    start_seq: Option<u64>,
) -> Result<Vec<u8>, ConnectorError> {
    let (deliver_policy, opt_start_seq) = match start_seq {
        Some(s) if s > 0 => ("by_start_sequence", Some(s)),
        _ => ("all", None),
    };
    let req = ConsumerCreateReq {
        stream_name: stream,
        config: ConsumerCreateCfg {
            durable_name: durable,
            ack_policy: "explicit",
            ack_wait: ack_wait_ms.saturating_mul(1_000_000),
            filter_subject,
            deliver_policy,
            opt_start_seq,
        },
    };
    serde_json::to_vec(&req)
        .map_err(|e| ConnectorError::Protocol(format!("serialize CONSUMER.CREATE: {e}")))
}

pub(super) fn encode_ephemeral_pull_consumer_req(
    stream: &str,
    filter_subject: &str,
    start_seq: u64,
) -> Result<Vec<u8>, ConnectorError> {
    let req = EphemeralConsumerReq {
        stream_name: stream,
        config: EphemeralConsumerCfg {
            ack_policy: "none",
            filter_subject,
            deliver_policy: "by_start_sequence",
            opt_start_seq: start_seq.max(1),
            inactive_threshold: 30_000_000_000,
        },
    };
    serde_json::to_vec(&req)
        .map_err(|e| ConnectorError::Protocol(format!("serialize ephemeral CONSUMER.CREATE: {e}")))
}

pub(super) fn encode_pull_next_req(
    batch_size: usize,
    requested_expires: Duration,
    io_timeout: Duration,
    no_wait: bool,
) -> Result<(Vec<u8>, Duration), ConnectorError> {
    let batch = batch_size.max(1);
    let eff_expires = clamp_pull_expires(requested_expires, io_timeout);
    let req = PullNextReq {
        batch,
        expires: (!no_wait).then(|| (eff_expires.as_nanos() as u64).max(1_000_000)),
        no_wait,
    };
    let body = serde_json::to_vec(&req)
        .map_err(|e| ConnectorError::Protocol(format!("serialize MSG.NEXT: {e}")))?;
    let budget = if no_wait {
        io_timeout.min(Duration::from_secs(2))
    } else {
        eff_expires
            .saturating_add(Duration::from_millis(500))
            .min(io_timeout.max(eff_expires))
    };
    Ok((body, budget))
}

pub(super) fn parse_consumer_info_resp(
    raw: &[u8],
    op: &str,
    stream: &str,
    durable: &str,
    allow_404: bool,
) -> Result<Option<ConsumerInfo>, ConnectorError> {
    let resp: ConsumerInfoResp = serde_json::from_slice(raw)
        .map_err(|e| ConnectorError::Protocol(format!("parse {op}: {e}")))?;
    if allow_404 {
        if let Some(ref err) = resp.error {
            if err.code == 404 || err.err_code == 10014 {
                return Ok(None);
            }
        }
    }
    check_js_err(op, resp.error.as_ref())?;
    let cfg = resp.config.unwrap_or_default();
    Ok(Some(ConsumerInfo {
        stream_name: if resp.stream_name.is_empty() { stream.to_string() } else { resp.stream_name },
        name: if resp.name.is_empty() { durable.to_string() } else { resp.name },
        durable_name: if cfg.durable_name.is_empty() { durable.to_string() } else { cfg.durable_name },
        ack_policy: cfg.ack_policy,
        ack_wait_ns: cfg.ack_wait,
        deliver_subject: cfg.deliver_subject.filter(|s| !s.is_empty()),
        filter_subject: cfg.filter_subject.filter(|s| !s.is_empty()),
        filter_subjects: cfg.filter_subjects.into_iter().filter(|s| !s.is_empty()).collect(),
        delivered_stream_seq: resp.delivered.as_ref().map_or(0, |d| d.stream_seq),
        ack_floor_stream_seq: resp.ack_floor.as_ref().map_or(0, |a| a.stream_seq),
        ack_floor_consumer_seq: resp.ack_floor.as_ref().map_or(0, |a| a.consumer_seq),
        num_pending: resp.num_pending,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_consumer_handles_wildcard_omitted_filter_and_rejects_filter_subjects() {
        let base = ConsumerInfo {
            stream_name: "S".into(), name: "C".into(), durable_name: "C".into(),
            ack_policy: "explicit".into(), ..Default::default()
        };
        validate_existing_pull_consumer(&base, ">").expect("filter_subject=None valid for '>'");
        assert!(validate_existing_pull_consumer(&base, "s.v1").is_err(), "None must reject narrower filter");

        let mut with_multi = base.clone();
        with_multi.filter_subjects = vec!["a".into()];
        assert!(validate_existing_pull_consumer(&with_multi, ">").is_err(), "filter_subjects must reject");

        let mut with_narrow = base;
        with_narrow.filter_subject = Some("s.v1".into());
        assert!(validate_existing_pull_consumer(&with_narrow, ">").is_err(), "narrower filter must reject '>'");

        let raw = br#"{"stream_name":"S","name":"C","config":{"durable_name":"C","ack_policy":"explicit","filter_subjects":["a","b"]}}"#;
        let parsed = parse_consumer_info_resp(raw, "CONSUMER.INFO", "S", "C", false).unwrap().unwrap();
        assert_eq!(parsed.filter_subjects, vec!["a", "b"]);
        assert!(validate_existing_pull_consumer(&parsed, ">").is_err());
    }
}
