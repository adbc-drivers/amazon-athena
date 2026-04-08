// Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

pub(crate) struct Backoff {
    current: std::time::Duration,
    max: std::time::Duration,
    multiplier: f64,
}

impl Backoff {
    pub(crate) fn new(initial: u64, max: u64, multiplier: f64) -> Self {
        Self {
            current: std::time::Duration::from_millis(initial),
            max: std::time::Duration::from_millis(max),
            multiplier,
        }
    }

    pub(crate) fn next_delay(&mut self) -> std::time::Duration {
        let delay = self.current;
        let next_millis = (delay.as_millis() as f64 * self.multiplier) as u64;
        self.current = std::cmp::min(std::time::Duration::from_millis(next_millis), self.max);

        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.subsec_nanos())
            .unwrap_or(0);
        let jitter_factor = 0.8 + ((nanos % 401) as f64 / 1000.0);
        let jittered_millis = (delay.as_millis() as f64 * jitter_factor) as u64;

        std::time::Duration::from_millis(jittered_millis)
    }
}
