// Copyright (C) 2026 Qomicex Launcher Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

use std::time::{Duration, Instant};

const TTL: Duration = Duration::from_secs(600);

#[derive(Default, Clone, Copy)]
pub(crate) struct OriginStats {
    last: Option<Instant>,
    requests: u64,
    failures: u64,
    limited: u64,
    ranges: u64,
    partial: u64,
    bodies: u64,
    first_byte: f64,
    rate: f64,
    trials: u64,
    gains: u64,
}

impl OriginStats {
    pub fn last_activity(&self) -> Option<Instant> {
        self.last
    }

    pub fn fresh(&self, now: Instant) -> bool {
        self.last
            .is_some_and(|last| now.saturating_duration_since(last) < TTL)
    }

    fn touch(&mut self) {
        let now = Instant::now();
        if !self.fresh(now) {
            *self = Self::default();
        }
        self.last = Some(now);
    }

    pub fn response(&mut self, status: Option<u16>, range: bool) {
        self.touch();
        self.requests += 1;
        self.failures += u64::from(status.is_none());
        self.limited += u64::from(status == Some(429));
        self.ranges += u64::from(range);
        self.partial += u64::from(range && status == Some(206));
    }

    pub fn body(&mut self, first_byte: Duration, elapsed: Duration, bytes: u64) {
        if bytes == 0 {
            return;
        }
        self.touch();
        self.bodies += 1;
        self.first_byte = smooth(self.first_byte, first_byte.as_secs_f64());
        if bytes >= 32 * 1024 && elapsed >= Duration::from_millis(100) {
            self.rate = smooth(self.rate, bytes as f64 / elapsed.as_secs_f64());
        }
    }

    pub fn split(&mut self, improved: bool) {
        self.touch();
        self.trials += 1;
        self.gains += u64::from(improved);
    }

    pub fn setup(&self) -> f64 {
        if self.bodies >= 3 && self.fresh(Instant::now()) {
            self.first_byte.max(0.1)
        } else {
            0.1
        }
    }

    pub fn summary(&self) -> String {
        format!("requests={} send_errors={} http429={} range206={}/{} bodies={} first_body_ms={:.0} body_Bps={:.0} split_gains={}/{}",
            self.requests, self.failures, self.limited, self.partial, self.ranges,
            self.bodies, self.first_byte * 1000.0, self.rate, self.gains, self.trials)
    }
}

fn smooth(prev: f64, sample: f64) -> f64 {
    if prev == 0.0 {
        sample
    } else {
        prev * 0.8 + sample * 0.2
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn learning_requires_samples_and_expires() {
        let mut stats = OriginStats::default();
        for _ in 0..3 {
            assert_eq!(stats.setup(), 0.1);
            stats.body(Duration::from_millis(600), Duration::from_secs(1), 65536);
        }
        assert!((stats.setup() - 0.6).abs() < 0.001);
        assert_eq!(stats.rate, 65536.0);
        stats.last = Some(Instant::now() - TTL);
        assert_eq!(stats.setup(), 0.1);
        stats.response(Some(429), true);
        assert_eq!(stats.bodies, 0);
        stats.response(None, false);
        stats.response(Some(206), true);
        stats.split(true);
        stats.split(false);
        assert_eq!(stats.summary(), "requests=3 send_errors=1 http429=1 range206=1/2 bodies=0 first_body_ms=0 body_Bps=0 split_gains=1/2");
    }
}
