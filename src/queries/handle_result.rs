use apalis_core::{
    backend::{TaskResult, persistence::ClaimToken},
    task::status::Status,
};
use serde::Serialize;
use sqlx::Executor;

use crate::error::Error;

/// Serialized result payload including the current attempt and status
pub type Payload = TaskResult<serde_json::Value>;

/// Parse the Apalis 1.2 RetryAfterError display format, as Redis 1.2 does.
/// Require the outer wrapper and use the last duration delimiter because the
/// source error can itself contain one. Rust Duration Debug emits s/ms/µs/ns.
/// Convert to seconds and round upward with floating-point arithmetic, like Redis.
/// Malformed, unsupported, or oversized delays fall back to ordinary retries.
/// Limit delays to i32::MAX seconds (about 68 years) to keep PostgreSQL interval
/// and timestamp arithmetic bounded, including for untrusted error strings.
fn retry_delay_seconds(error: &str) -> Option<i32> {
    let wrapped = error.strip_prefix("RetryAfterError: ")?;
    let (_, duration) = wrapped.rsplit_once(", duration: ")?;

    let (amount, factor) = [("ms", 1e-3), ("µs", 1e-6), ("ns", 1e-9), ("s", 1.0)]
        .into_iter()
        .find_map(|(unit, factor)| duration.strip_suffix(unit).map(|n| (n, factor)))?;
    // Match Redis's decimal syntax; f64 parsing rejects malformed dot sequences.
    if !amount.bytes().all(|b| b.is_ascii_digit() || b == b'.') {
        return None;
    }

    let seconds = (amount.parse::<f64>().ok()? * factor).ceil();
    if !seconds.is_finite() || seconds < 0.0 || seconds > f64::from(i32::MAX) {
        return None;
    }

    Some(seconds as i32)
}

/// An acknowledgement for the specific claim that produced the result.
#[derive(Debug, Clone)]
pub struct ClaimedResult {
    /// Execution result.
    pub result: Payload,
    /// Claim token captured at dispatch.
    pub claim_token: ClaimToken,
}

/// Ack multiple tasks, given a worker and the claims that produced the results.
pub async fn handle_results<E>(
    executor: &mut E,
    results: &[ClaimedResult],
    worker_id: &str,
) -> Result<u64, Error>
where
    for<'e> &'e mut E: Executor<'e, Database = sqlx::Postgres>,
{
    #[derive(Serialize)]
    struct Acknowledgement<'a> {
        #[serde(flatten)]
        payload: &'a Payload,
        claim_token: &'a ClaimToken,
        retry_delay_seconds: Option<i32>,
    }

    let acknowledgements = results
        .iter()
        .map(|claimed| Acknowledgement {
            payload: &claimed.result,
            claim_token: &claimed.claim_token,
            retry_delay_seconds: if claimed.result.status == Status::Failed {
                claimed
                    .result
                    .result
                    .as_ref()
                    .err()
                    .and_then(|error| retry_delay_seconds(error))
            } else {
                None
            },
        })
        .collect::<Vec<_>>();
    let payload_json = serde_json::to_value(acknowledgements).map_err(Error::JsonError)?;

    let result = sqlx::query_file!("queries/task/handle_result.sql", payload_json, worker_id)
        .execute(executor)
        .await?;

    Ok(result.rows_affected())
}

#[cfg(test)]
mod tests {
    use super::retry_delay_seconds;
    use apalis_core::error::RetryAfterError;
    use std::time::Duration;

    #[test]
    fn parses_actual_retry_after_errors_and_rounds_up() {
        for (duration, seconds) in [
            (Duration::ZERO, 0),
            (Duration::from_secs(4), 4),
            (Duration::from_millis(1500), 2),
            (Duration::from_millis(1), 1),
            (Duration::from_micros(1500), 1),
            (Duration::from_micros(1), 1),
            (Duration::from_nanos(1), 1),
            (Duration::from_nanos(999_999_999), 1),
            (Duration::new(1, 1), 2),
            (Duration::from_secs(i32::MAX as u64), i32::MAX),
        ] {
            let error = RetryAfterError::new("source, duration: 999s", duration);
            assert_eq!(
                retry_delay_seconds(&error.to_string()),
                Some(seconds),
                "{error}"
            );
        }
    }

    #[test]
    fn matches_redis_decimal_parsing_and_float_rounding() {
        for (amount, expected) in [
            (".5s", 1),
            ("1.s", 1),
            ("0.0000000001s", 1),
            // Like Redis, f64 can lose tiny fractions of very large delays.
            ("1000000000.000000001s", 1_000_000_000),
        ] {
            let error = format!("RetryAfterError: source, duration: {amount}");
            assert_eq!(retry_delay_seconds(&error), Some(expected), "{error}");
        }
    }

    #[test]
    fn ignores_ordinary_malformed_unsupported_and_overflowing_errors() {
        for error in [
            "ordinary, duration: 1s",
            "source mentions RetryAfterError: error, duration: 1s",
            "RetryAfterError: source",
            "RetryAfterError: source, duration: ",
            "RetryAfterError: source, duration: -1s",
            "RetryAfterError: source, duration: +1s",
            "RetryAfterError: source, duration: NaNs",
            "RetryAfterError: source, duration: infs",
            "RetryAfterError: source, duration: 1e3s",
            "RetryAfterError: source, duration: 1.2.3s",
            "RetryAfterError: source, duration: 1 s",
            "RetryAfterError: source, duration: 1s trailing",
            "RetryAfterError: source, duration: 1m",
            "RetryAfterError: source, duration: 1us",
            "RetryAfterError: source, duration: 2147483647.5s",
            "RetryAfterError: source, duration: 18446744073709551615s",
            "RetryAfterError: source, duration: 340282366920938463463374607431768211455.0s",
            "RetryAfterError: source, duration: 999999999999999999999999999999999999999999999999s",
        ] {
            assert_eq!(retry_delay_seconds(error), None, "{error}");
        }
    }
}
