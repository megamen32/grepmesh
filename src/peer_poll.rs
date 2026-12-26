//! When to ask a machine again for a page of results it failed to deliver.
//! The question carries its own cursor, so asking twice returns the same page.
use std::{future::Future, time::Duration};

/// Failed questions in a row after which the machine counts as gone.
const TRIES: u32 = 4;

/// The pause before the next question, or `None` to keep what has arrived.
fn next_pause(failed_in_a_row: u32, time_left: Duration) -> Option<Duration> {
    let pause = Duration::from_millis(200 * (1 << failed_in_a_row.min(TRIES)));
    (failed_in_a_row < TRIES && pause < time_left).then_some(pause)
}

pub(crate) async fn ask_until_answered<T, E, F>(
    deadline: tokio::time::Instant,
    mut ask: impl FnMut() -> F,
) -> Result<T, E>
where
    F: Future<Output = Result<T, E>>,
{
    let mut failed = 0;
    loop {
        let error = match ask().await {
            Ok(answer) => return Ok(answer),
            Err(error) => error,
        };
        failed += 1;
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        let Some(pause) = next_pause(failed, left) else {
            return Err(error);
        };
        tokio::time::sleep(pause).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
