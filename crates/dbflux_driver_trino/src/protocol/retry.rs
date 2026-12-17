use std::time::Duration;

/// Attempts per request, counting the first one.
pub(crate) const MAX_ATTEMPTS: u32 = 5;

const DEFAULT_THROTTLE_DELAY: Duration = Duration::from_secs(1);
const MAX_THROTTLE_DELAY: Duration = Duration::from_secs(10);
const UNAVAILABLE_BASE_MS: u64 = 50;
const UNAVAILABLE_JITTER_MS: u64 = 50;

/// How long to wait before retrying a response with `status`, or `None` when
/// the response is final.
///
/// 429 honours `Retry-After` (seconds); 502, 503 and 504 wait 50-100 ms. The
/// jitter is supplied by the caller so the decision stays deterministic.
pub(crate) fn retry_delay(
    status: u16,
    retry_after: Option<&str>,
    jitter_source: u64,
) -> Option<Duration> {
    match status {
        429 => Some(
            retry_after
                .and_then(|value| value.trim().parse::<u64>().ok())
                .map(Duration::from_secs)
                .unwrap_or(DEFAULT_THROTTLE_DELAY)
                .min(MAX_THROTTLE_DELAY),
        ),
        502..=504 => Some(Duration::from_millis(
            UNAVAILABLE_BASE_MS + jitter_source % (UNAVAILABLE_JITTER_MS + 1),
        )),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::retry_delay;
    use std::time::Duration;

    #[test]
    fn throttling_honours_retry_after_up_to_the_cap() {
        assert_eq!(retry_delay(429, Some("2"), 0), Some(Duration::from_secs(2)));
        assert_eq!(
            retry_delay(429, Some("3600"), 0),
            Some(Duration::from_secs(10))
        );
        assert_eq!(retry_delay(429, None, 0), Some(Duration::from_secs(1)));
        assert_eq!(
            retry_delay(429, Some("soon"), 0),
            Some(Duration::from_secs(1))
        );
    }

    #[test]
    fn unavailable_statuses_wait_fifty_to_one_hundred_milliseconds() {
        for status in [502, 503, 504] {
            for jitter in [0, 1, 49, 50, 51, 12345] {
                let delay = retry_delay(status, None, jitter).unwrap();
                assert!(delay >= Duration::from_millis(50), "{delay:?}");
                assert!(delay <= Duration::from_millis(100), "{delay:?}");
            }
        }
    }

    #[test]
    fn other_statuses_are_final() {
        for status in [200, 400, 401, 404, 500] {
            assert_eq!(retry_delay(status, None, 0), None);
        }
    }
}
