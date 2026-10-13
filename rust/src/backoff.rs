// Copyright (c) 2026 ADBC Drivers Contributors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//         http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
