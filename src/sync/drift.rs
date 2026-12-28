//! Decides how a listener gets back in step with the room.
//!
//! We own the audio samples, so unlike the browser we rarely need to seek:
//! - a few hundredths of a second: play up to 0.8% faster or slower, which nobody hears
//! - more, and steadily so: jump, using audio that is already buffered when possible
//! - seconds: jump at once

const RATE_DEADBAND: f64 = 0.03;
const MAX_RATE: f64 = 0.008;
const JUMP_THRESHOLD: f64 = 0.12;
const MAX_THRESHOLD: f64 = 1.5;
const HARD_DRIFT: f64 = 2.0;
const SETTLE_MS: f64 = 1500.0;
const BACKOFF_WINDOW_MS: f64 = 45_000.0;
const READINGS: usize = 5;
const MAX_LEAD: f64 = 2.0;

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Correction {
    /// Play at this speed.
    Rate(f64),
    /// Move by this many seconds (positive is forwards).
    Jump(f64),
}

pub struct DriftController {
    history: Vec<f64>,
    corrections: Vec<f64>,
    last_correction: f64,
    measuring_seek: bool,
    /// How long a real seek costs on this computer. Learned, and kept between songs.
    lead: f64,
}

impl Default for DriftController {
    fn default() -> Self {
        Self {
            history: Vec::new(),
            corrections: Vec::new(),
            last_correction: f64::NEG_INFINITY,
            measuring_seek: false,
            lead: 0.25,
        }
    }
}

impl DriftController {
    pub fn reset(&mut self) {
        *self = Self { lead: self.lead, ..Self::default() };
    }

    pub fn clear_history(&mut self) {
        self.history.clear();
    }

    pub fn lead(&self) -> f64 {
        self.lead
    }

    /// Record a jump. `sought` means the audio had to be reloaded, so its cost is worth measuring.
    pub fn note_jump(&mut self, sought: bool, now: f64) {
        self.corrections.push(now);
        self.last_correction = now;
        self.measuring_seek = sought;
        self.history.clear();
    }

    fn recent(&mut self, now: f64) -> i32 {
        self.corrections.retain(|t| now - t < BACKOFF_WINDOW_MS);
        self.corrections.len() as i32
    }

    /// `drift` is the room's position minus ours, so positive means we are behind.
    pub fn update(&mut self, drift: f64, now: f64) -> Correction {
        let recent = self.recent(now);
        let since = now - self.last_correction;
        if since < SETTLE_MS * f64::from(recent.clamp(1, 4)) && drift.abs() < HARD_DRIFT {
            if self.measuring_seek && since >= SETTLE_MS / 2.0 {
                self.measuring_seek = false;
                self.lead = (self.lead + drift * 0.8).clamp(0.0, MAX_LEAD);
            }
            return Correction::Rate(1.0);
        }
        if since < SETTLE_MS {
            return Correction::Rate(1.0);
        }
        self.measuring_seek = false;
        if drift.abs() >= HARD_DRIFT {
            return Correction::Jump(drift);
        }

        self.history.push(drift);
        if self.history.len() > READINGS {
            self.history.remove(0);
        }
        if self.history.len() < READINGS {
            return Correction::Rate(1.0);
        }
        let mut sorted = self.history.clone();
        sorted.sort_by(f64::total_cmp);
        let typical = sorted[READINGS / 2];

        // Repeated jumps raise the bar, so a poor connection doesn't stutter forever.
        let limit = (JUMP_THRESHOLD * 1.6_f64.powi((recent - 2).max(0))).min(MAX_THRESHOLD);
        if sorted[0] > limit || sorted[READINGS - 1] < -limit {
            return Correction::Jump(typical);
        }
        if typical.abs() < RATE_DEADBAND {
            return Correction::Rate(1.0);
        }
        Correction::Rate(1.0 + (typical * 0.2).clamp(-MAX_RATE, MAX_RATE))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn feed(d: &mut DriftController, drift: f64, from: f64, n: usize) -> Correction {
        (0..n).fold(Correction::Rate(1.0), |_, i| d.update(drift, from + i as f64 * 250.0))
    }

    #[test]
    fn small_drift_changes_speed_only() {
        let mut d = DriftController::default();
        assert_eq!(feed(&mut d, 0.01, 0.0, 6), Correction::Rate(1.0));
        let Correction::Rate(fast) = feed(&mut d, 0.1, 5000.0, 6) else { panic!() };
        assert!(fast > 1.0 && fast <= 1.0 + MAX_RATE);
        let Correction::Rate(slow) = feed(&mut d, -0.1, 9000.0, 6) else { panic!() };
        assert!(slow < 1.0);
    }

    #[test]
    fn jitter_never_jumps_but_steady_drift_does() {
        let mut d = DriftController::default();
        for i in 0..40 {
            let noisy = if i % 2 == 0 { 0.4 } else { -0.4 };
            assert!(matches!(d.update(noisy, i as f64 * 250.0), Correction::Rate(_)));
        }
        d.reset();
        assert_eq!(feed(&mut d, 0.5, 0.0, 5), Correction::Jump(0.5));
    }

    #[test]
    fn large_drift_jumps_at_once() {
        assert_eq!(DriftController::default().update(-3.0, 0.0), Correction::Jump(-3.0));
    }

    #[test]
    fn learns_what_a_seek_costs() {
        let mut d = DriftController::default();
        d.note_jump(true, 0.0);
        d.update(0.5, 1000.0);
        assert!((d.lead() - 0.65).abs() < 1e-9);
        d.reset();
        assert!((d.lead() - 0.65).abs() < 1e-9);
    }
}
