//! Estimates how far the host's clock is from ours (NTP style).
//!
//! Computers are routinely seconds apart, so comparing timestamps between them directly
//! shows up as constant false drift.

const MAX_RTT_MS: f64 = 5000.0;
const MAX_AGE_MS: f64 = 3.0 * 60.0 * 1000.0;
const MAX_SAMPLES: usize = 10;

#[derive(Clone, Copy)]
struct Sample {
    rtt: f64,
    offset: f64,
    at: f64,
}

#[derive(Default)]
pub struct ClockSync {
    samples: Vec<Sample>,
    best: Option<Sample>,
}

impl ClockSync {
    pub fn reset(&mut self) {
        *self = Self::default();
    }

    /// `sent_at` and `received_at` are on our clock, `host_at` is on the host's.
    pub fn add_sample(&mut self, sent_at: f64, host_at: f64, received_at: f64) -> bool {
        let rtt = received_at - sent_at;
        if !rtt.is_finite() || !host_at.is_finite() || !(0.0..=MAX_RTT_MS).contains(&rtt) {
            return false;
        }
        self.samples.push(Sample { rtt, offset: host_at - (sent_at + received_at) / 2.0, at: received_at });
        self.samples.retain(|s| received_at - s.at < MAX_AGE_MS);
        if self.samples.len() > MAX_SAMPLES {
            self.samples.remove(0);
        }
        // The quickest round trip has the least room for asymmetric delay, so trust it most.
        self.best = self.samples.iter().rev().copied().min_by(|a, b| a.rtt.total_cmp(&b.rtt));
        true
    }

    pub fn rtt(&self) -> Option<f64> {
        self.best.map(|s| s.rtt)
    }

    pub fn to_local(&self, host_at: f64) -> Option<f64> {
        self.best.filter(|_| host_at.is_finite()).map(|s| host_at - s.offset)
    }

    pub fn to_host(&self, local_at: f64) -> Option<f64> {
        self.best.map(|s| local_at + s.offset)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn removes_a_large_clock_error() {
        let mut c = ClockSync::default();
        assert_eq!(c.to_local(5.0), None);
        // The host is 45 s ahead and each way takes 50 ms.
        assert!(c.add_sample(1000.0, 46_050.0, 1100.0));
        assert_eq!(c.to_local(46_050.0), Some(1050.0));
        assert_eq!(c.to_host(1050.0), Some(46_050.0));
    }

    #[test]
    fn trusts_the_fastest_round_trip() {
        let mut c = ClockSync::default();
        c.add_sample(0.0, 1040.0, 80.0);
        c.add_sample(1000.0, 2900.0, 2000.0); // slow and lopsided
        assert_eq!(c.rtt(), Some(80.0));
        assert_eq!(c.to_host(0.0), Some(1000.0));
        assert!(!c.add_sample(0.0, 0.0, 9000.0));
        assert!(!c.add_sample(10.0, 0.0, 0.0));
    }
}
