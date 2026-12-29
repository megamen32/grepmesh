//! What an open Console result stream does after one recheck of the browser
//! login. Pure: the check result and the count of earlier "verifier
//! unavailable" answers go in, the decision comes out.
//!
//! A refused login ends the stream at once. A login verifier that is briefly
//! unreachable only holds the stream: no result is released while held, and
//! the stream ends after `MAX_UNAVAILABLE_CHECKS` unavailable answers in a row.
use axum::http::StatusCode;

/// Consecutive "verifier unavailable" answers tolerated before the stream ends.
pub(crate) const MAX_UNAVAILABLE_CHECKS: u32 = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StreamAuth {
    /// The login is valid: results may be sent.
    Release,
    /// The verifier did not answer: send nothing, check again. Carries the new
    /// count of consecutive unavailable answers.
    Hold(u32),
    /// The login was refused or stayed unverifiable: end the stream.
    Revoke,
}

pub(crate) fn next_stream_auth(check: Result<(), StatusCode>, unavailable: u32) -> StreamAuth {
    match check {
        Ok(()) => StreamAuth::Release,
        Err(StatusCode::SERVICE_UNAVAILABLE) if unavailable + 1 < MAX_UNAVAILABLE_CHECKS => {
            StreamAuth::Hold(unavailable + 1)
        }
        Err(_) => StreamAuth::Revoke,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn verifier_hiccup_holds_while_refusal_revokes() {
        let unavailable = Err(StatusCode::SERVICE_UNAVAILABLE);
        let cases = [
            (Ok(()), 0, StreamAuth::Release),
            (Ok(()), 3, StreamAuth::Release),
            (unavailable, 0, StreamAuth::Hold(1)),
            (unavailable, 3, StreamAuth::Hold(4)),
            (unavailable, 4, StreamAuth::Revoke),
            (Err(StatusCode::UNAUTHORIZED), 0, StreamAuth::Revoke),
            (Err(StatusCode::FORBIDDEN), 2, StreamAuth::Revoke),
        ];
        for (check, before, expected) in cases {
            assert_eq!(
                next_stream_auth(check, before),
                expected,
                "{check:?} after {before}"
            );
        }
    }
}
