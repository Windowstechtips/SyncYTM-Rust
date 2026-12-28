//! Pure room-sync maths and rules: no network, audio or UI, so all of it can be unit tested.
//! The wire protocol is specified in the web repository, `docs/SYNC_PROTOCOL.md`.
//!
//! Positions are in seconds. Timestamps are in milliseconds of the local clock.

pub mod clock;
pub mod drift;
pub mod host;
pub mod queue;

/// Longest delivery delay we are willing to believe before ignoring a timestamp.
const MAX_TRANSIT_MS: f64 = 10_000.0;

/// "The room was at `pos` at the moment `at`."
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Anchor {
    pub pos: f64,
    pub at: f64,
    /// The host has not confirmed this position by actually playing yet.
    pub provisional: bool,
}

impl Anchor {
    pub fn position(&self, playing: bool, now: f64) -> f64 {
        let moved = if playing { (now - self.at) / 1000.0 } else { 0.0 };
        (self.pos + moved).max(0.0)
    }
}

/// The local time a remote position refers to. A timestamp that is missing or implausible
/// (unknown clock, bad offset) falls back to the moment of arrival.
pub fn anchor_time(local_at: Option<f64>, now: f64) -> f64 {
    match local_at {
        Some(at) if at.is_finite() && now - at >= -1000.0 && now - at <= MAX_TRANSIT_MS => at.min(now),
        _ => now,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn anchor_moves_only_while_playing() {
        let a = Anchor { pos: 10.0, at: 1000.0, provisional: false };
        assert_eq!(a.position(true, 3500.0), 12.5);
        assert_eq!(a.position(false, 3500.0), 10.0);
    }

    #[test]
    fn implausible_timestamps_fall_back_to_arrival() {
        assert_eq!(anchor_time(Some(900.0), 1000.0), 900.0);
        assert_eq!(anchor_time(Some(1200.0), 1000.0), 1000.0);
        assert_eq!(anchor_time(Some(-60_000.0), 1000.0), 1000.0);
        assert_eq!(anchor_time(None, 1000.0), 1000.0);
    }
}
