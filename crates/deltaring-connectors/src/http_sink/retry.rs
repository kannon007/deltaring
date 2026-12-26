//! Cancellable Retry Backoff & Parallel Chunk Delivery (`http_sink::retry`).

#![forbid(unsafe_code)]

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use deltaring_connector::ConnectorError;

use crate::error::LakehouseError;
use crate::http_sync::{HttpMethod, SyncHttpClient};

use super::codec::EncodedHttpChunk;
use super::ResolvedHttpMeta;

pub const BASE_RETRY_BACKOFF_MS: u64 = 25;
pub const MAX_RETRY_BACKOFF_MS: u64 = 5_000;
pub const MAX_RETRY_AFTER_SECS: u64 = 30;
const CANCEL_SLEEP_SLICE: Duration = Duration::from_millis(50);
const STOPPED_BACKOFF_MSG: &str = "HTTP sink stopped during retry backoff";

/// Parses a numeric `Retry-After` header (integer seconds), capped at [`MAX_RETRY_AFTER_SECS`].
pub fn parse_retry_after(raw: &str) -> Option<Duration> {
    let t = raw.trim();
    if t.is_empty() || !t.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    Some(Duration::from_secs(t.parse::<u64>().ok()?.min(MAX_RETRY_AFTER_SECS)))
}

/// Computes bounded retry backoff, honoring numeric `Retry-After` when present and falling back to
/// exponential backoff (`25ms * 2^attempt`, capped at `5_000ms`).
pub fn compute_retry_delay(attempt: u32, retry_after: Option<&str>) -> Duration {
    if let Some(ra) = retry_after.and_then(parse_retry_after) {
        return ra;
    }
    let ms = BASE_RETRY_BACKOFF_MS
        .saturating_mul(1u64 << attempt.min(10))
        .min(MAX_RETRY_BACKOFF_MS);
    Duration::from_millis(ms)
}

pub(crate) struct SendCtx<'a> {
    pub(crate) method: HttpMethod,
    pub(crate) url: &'a str,
    pub(crate) safe_url: &'a str,
    pub(crate) default_content_type: Option<&'a str>,
    pub(crate) meta: &'a ResolvedHttpMeta,
    pub(crate) retry_statuses: &'a [u16],
    pub(crate) max_retries: u32,
    pub(crate) txn_label: &'a str,
}

/// Sleeps for `delay` in `<= 50ms` cancellable slices, returning immediately with
/// `ConnectorError::Transport` if `stop` is asserted.
pub(crate) fn sleep_cancellable(delay: Duration, stop: &AtomicBool) -> Result<(), ConnectorError> {
    if stop.load(Ordering::Acquire) {
        return Err(ConnectorError::Transport(STOPPED_BACKOFF_MSG.into()));
    }
    if delay.is_zero() {
        return Ok(());
    }
    let deadline = Instant::now() + delay;
    while Instant::now() < deadline {
        if stop.load(Ordering::Acquire) {
            return Err(ConnectorError::Transport(STOPPED_BACKOFF_MSG.into()));
        }
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            break;
        }
        std::thread::sleep(rem.min(CANCEL_SLEEP_SLICE));
    }
    if stop.load(Ordering::Acquire) {
        return Err(ConnectorError::Transport(STOPPED_BACKOFF_MSG.into()));
    }
    Ok(())
}

pub(crate) fn send_chunks_parallel(
    client: &SyncHttpClient,
    ctx: &SendCtx<'_>,
    chunks: &[EncodedHttpChunk],
    delivered: &[AtomicBool],
    parallel_workers: usize,
) -> Result<u64, ConnectorError> {
    let (next, aborted) = (AtomicUsize::new(0), AtomicBool::new(false));
    let workers = chunks.len().min(parallel_workers.max(1));
    std::thread::scope(|s| {
        let handles: Vec<_> = (0..workers)
            .map(|_| {
                let (cli, nxt, stop) = (client.clone(), &next, &aborted);
                s.spawn(move || -> Result<u64, ConnectorError> {
                    let mut rows = 0u64;
                    while !stop.load(Ordering::Acquire) {
                        let idx = nxt.fetch_add(1, Ordering::Relaxed);
                        let Some(chunk) = chunks.get(idx) else { break };
                        if delivered[idx].load(Ordering::Acquire) {
                            rows += chunk.row_count;
                            continue;
                        }
                        match send_chunk_with_retry(&cli, ctx, chunk, stop) {
                            Ok(n) => {
                                delivered[idx].store(true, Ordering::Release);
                                rows += n;
                            }
                            Err(e) => {
                                stop.store(true, Ordering::Release);
                                return Err(e);
                            }
                        }
                    }
                    Ok(rows)
                })
            })
            .collect();
        let (mut total, mut primary_err, mut fallback_err) = (0u64, None::<ConnectorError>, None::<ConnectorError>);
        for h in handles {
            match h.join() {
                Ok(Ok(n)) => total += n,
                Ok(Err(e)) => {
                    let is_stop = matches!(&e, ConnectorError::Transport(m) if m == STOPPED_BACKOFF_MSG);
                    if !is_stop && primary_err.is_none() {
                        primary_err = Some(e);
                    } else if fallback_err.is_none() {
                        fallback_err = Some(e);
                    }
                }
                Err(_) => {
                    if primary_err.is_none() {
                        primary_err = Some(ConnectorError::Transport("HTTP bulk sink worker panicked".into()));
                    }
                }
            }
        }
        primary_err.or(fallback_err).map_or(Ok(total), Err)
    })
}

pub(crate) fn send_chunk_with_retry(
    client: &SyncHttpClient,
    ctx: &SendCtx<'_>,
    chunk: &EncodedHttpChunk,
    stop: &AtomicBool,
) -> Result<u64, ConnectorError> {
    let idemp_val = ctx.meta.idempotency_header.as_ref().map(|_| format!("{}:{}", ctx.txn_label, chunk.chunk_index));
    let mut hdrs: Vec<(&str, &str)> = Vec::with_capacity(ctx.meta.base_headers.len() + 3);
    if let Some(ct) = ctx.default_content_type { hdrs.push(("Content-Type", ct)); }
    for (k, v) in &ctx.meta.base_headers { hdrs.push((k.as_str(), v.as_str())); }
    if let (Some(ref h), Some(ref sig)) = (&ctx.meta.hmac_header, &chunk.hmac_signature) {
        hdrs.push((h.as_str(), sig.as_str()));
    }
    if let (Some(ref h), Some(ref val)) = (&ctx.meta.idempotency_header, &idemp_val) {
        hdrs.push((h.as_str(), val.as_str()));
    }
    for attempt in 0..=ctx.max_retries {
        if stop.load(Ordering::Acquire) {
            return Err(ConnectorError::Transport(STOPPED_BACKOFF_MSG.into()));
        }
        match client.send(ctx.method, ctx.url, &ctx.meta.auth, &hdrs, &chunk.body) {
            Ok(resp) if (200..300).contains(&resp.status) => return Ok(chunk.row_count),
            Ok(resp) if ctx.retry_statuses.contains(&resp.status) => {
                if attempt == ctx.max_retries {
                    let msg = format!(
                        "HTTP {} {} chunk {} failed with retryable HTTP {} after {} retries: {}",
                        ctx.method.as_str(), ctx.safe_url, chunk.chunk_index, resp.status,
                        ctx.max_retries, ctx.meta.body_snippet(&resp.body),
                    );
                    return Err(ConnectorError::Transport(ctx.meta.scrub(msg)));
                }
                let delay = compute_retry_delay(attempt, resp.header("retry-after"));
                sleep_cancellable(delay, stop)?;
            }
            Ok(resp) => {
                let kind = match resp.status { 401 => "authentication failed", 403 => "access denied", _ => "rejected" };
                let msg = format!(
                    "HTTP {} {} chunk {} {} (HTTP {}): {}",
                    ctx.method.as_str(), ctx.safe_url, chunk.chunk_index, kind, resp.status,
                    ctx.meta.body_snippet(&resp.body),
                );
                return Err(ConnectorError::Protocol(ctx.meta.scrub(msg)));
            }
            Err(LakehouseError::InvalidInput(m)) => return Err(ConnectorError::InvalidInput(ctx.meta.scrub(m))),
            Err(e) => {
                let raw = e.to_string();
                let non_retryable_tls = is_non_retryable_transport(&raw);
                if non_retryable_tls || attempt == ctx.max_retries {
                    let msg = format!(
                        "HTTP {} {} chunk {} transport failed: {}",
                        ctx.method.as_str(), ctx.safe_url, chunk.chunk_index, raw,
                    );
                    return Err(if non_retryable_tls {
                        ConnectorError::Protocol(ctx.meta.scrub(msg))
                    } else {
                        ConnectorError::Transport(ctx.meta.scrub(msg))
                    });
                }
                let delay = compute_retry_delay(attempt, None);
                sleep_cancellable(delay, stop)?;
            }
        }
    }
    unreachable!("retry loop always returns")
}

fn is_non_retryable_transport(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("certificate")
        || lower.contains("unknown issuer")
        || lower.contains("not valid for name")
        || lower.contains("tls handshake")
        || lower.contains("invalid dns name")
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    #[test]
    fn sleep_cancellable_aborts_long_backoff_promptly() {
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let t0 = Instant::now();
        let h = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(25));
            stop_bg.store(true, Ordering::Release);
        });
        let err = sleep_cancellable(Duration::from_secs(30), &stop).unwrap_err();
        h.join().unwrap();
        assert!(t0.elapsed() < Duration::from_millis(250), "elapsed: {:?}", t0.elapsed());
        assert!(matches!(err, ConnectorError::Transport(ref m) if m == STOPPED_BACKOFF_MSG));
    }
}
