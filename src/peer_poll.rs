//! When to ask a machine again after its answer was lost. Asking twice is
//! safe: a page is asked for by its cursor, and a search starts once per
//! request id (see `repeated_start`).
use anyhow::{anyhow, Error, Result};
use std::{future::Future, time::Duration};
use tokio::time::{sleep, timeout_at, Instant};

/// Failed questions in a row after which the machine counts as gone.
const TRIES: u32 = 4;

/// The pause before the next question, or `None` to keep what has arrived.
fn next_pause(failed_in_a_row: u32, time_left: Duration) -> Option<Duration> {
    let pause = Duration::from_millis(200 * (1 << failed_in_a_row.min(TRIES)));
    (failed_in_a_row < TRIES && pause < time_left).then_some(pause)
}

/// When a machine hands over what it has, so that it arrives in time.
pub(crate) fn hand_over_after(whole_search: Duration) -> Duration {
    whole_search - (whole_search / 10).min(Duration::from_secs(1))
}

/// No answer came through. A refusal or a machine that is off stays as it is.
fn lost(status: Option<u16>, timed_out: bool) -> bool {
    timed_out || matches!(status, Some(502..=504))
}

pub(crate) fn lost_on_the_way(error: &Error) -> bool {
    error
        .downcast_ref::<reqwest::Error>()
        .is_some_and(|e| lost(e.status().map(|s| s.as_u16()), e.is_timeout()))
}

/// The first answer to `ask`, or why there was none before `deadline`.
pub(crate) async fn ask_until_answered<T, F>(
    deadline: Instant,
    worth_repeating: fn(&Error) -> bool,
    mut ask: impl FnMut() -> F,
) -> Result<T>
where
    F: Future<Output = Result<T>>,
{
    let mut failed = 0;
    loop {
        let error = match timeout_at(deadline, ask()).await {
            Ok(Ok(answer)) => return Ok(answer),
            Ok(Err(error)) if worth_repeating(&error) => error,
            Ok(Err(error)) => return Err(error),
            Err(_) => return Err(anyhow!("no answer before the search ended")),
        };
        failed += 1;
        let left = deadline.saturating_duration_since(Instant::now());
        let Some(pause) = next_pause(failed, left) else {
            return Err(error);
        };
        sleep(pause).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hands_over_a_tenth_and_at_most_a_second_early() {
        let ms = Duration::from_millis;
        for (whole, expected) in [(0, 0), (1_500, 1_350), (10_000, 9_000), (45_000, 44_000)] {
            assert_eq!(hand_over_after(ms(whole)), ms(expected));
        }
    }

    #[test]
    fn only_a_missing_answer_counts_as_lost() {
        for (status, timed_out, expected) in [
            (Some(502), false, true),
            (Some(504), false, true),
            (None, true, true),
            (Some(500), false, false),
            (Some(403), false, false),
            (None, false, false),
        ] {
            assert_eq!(lost(status, timed_out), expected, "{status:?} {timed_out}");
        }
    }

    #[test]
    fn asks_again_a_few_times_and_only_while_there_is_time() {
        let (plenty, ms) = (Duration::from_secs(30), Duration::from_millis);
        for (failed, left, expected) in [
            (1, plenty, Some(ms(400))),
            (2, plenty, Some(ms(800))),
            (3, plenty, Some(ms(1600))),
            (4, plenty, None),
            (u32::MAX, plenty, None),
            (1, ms(400), None),
            (1, Duration::ZERO, None),
        ] {
            assert_eq!(
                next_pause(failed, left),
                expected,
                "{failed} failed, {left:?} left"
            );
        }
    }
}
