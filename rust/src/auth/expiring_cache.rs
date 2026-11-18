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

use std::collections::HashMap;
use std::hash::Hash;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};
use std::time::{Duration, SystemTime};

pub(crate) trait Expires {
    fn expires_at(&self) -> Option<SystemTime>;
}

type Slot<V> = Arc<tokio::sync::Mutex<Option<V>>>;

/// A keyed cache of values that report their own expiry. A value is reused
/// until it is within the reuse margin of expiring, then fetched again with the
/// previous value; one fetch runs per key at a time. Entries are never removed.
pub(crate) struct ExpiringCache<K, V> {
    slots: LazyLock<Mutex<HashMap<K, Slot<V>>>>,
    reuse_margin: Duration,
}

impl<K: Hash + Eq + Clone, V: Clone + Expires> ExpiringCache<K, V> {
    pub(crate) const fn new(reuse_margin: Duration) -> Self {
        Self {
            slots: LazyLock::new(Mutex::default),
            reuse_margin,
        }
    }

    /// Returns the value for `key` while it expires no sooner than the reuse
    /// margin from now; otherwise runs `fetch` with the previous value and
    /// stores its result. Callers for the same key wait while a fetch runs; a
    /// failed fetch leaves the previous value in place.
    pub(crate) async fn get_or_fetch<E, Fut>(
        &self,
        key: &K,
        fetch: impl FnOnce(Option<V>) -> Fut,
    ) -> Result<V, E>
    where
        Fut: Future<Output = Result<V, E>>,
    {
        let slot = self.slot(key);
        let mut stored = slot.lock().await;
        if let Some(current) = stored.as_ref()
            && self.is_fresh(current)
        {
            return Ok(current.clone());
        }
        let fetched = fetch(stored.clone()).await?;
        *stored = Some(fetched.clone());
        Ok(fetched)
    }

    fn slot(&self, key: &K) -> Slot<V> {
        self.slots
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(key.clone())
            .or_default()
            .clone()
    }

    fn is_fresh(&self, value: &V) -> bool {
        match value.expires_at() {
            None => true,
            Some(expires_at) => SystemTime::now() + self.reuse_margin <= expires_at,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use googletest::prelude::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Clone, Debug, PartialEq)]
    struct Value {
        name: &'static str,
        expires_at: Option<SystemTime>,
    }

    impl Expires for Value {
        fn expires_at(&self) -> Option<SystemTime> {
            self.expires_at
        }
    }

    const MARGIN: Duration = Duration::from_secs(180);

    fn expiring_in(name: &'static str, seconds: u64) -> Value {
        Value {
            name,
            expires_at: Some(SystemTime::now() + Duration::from_secs(seconds)),
        }
    }

    async fn store(cache: &ExpiringCache<&'static str, Value>, key: &'static str, value: Value) {
        cache
            .get_or_fetch(&key, |_| async { Ok::<_, ()>(value) })
            .await
            .expect("stored");
    }

    mod get_or_fetch {
        use super::*;

        #[rstest::rstest]
        #[case::outside_the_margin(Some(200))]
        #[case::never_expires(None)]
        #[tokio::test]
        async fn test_returns_a_fresh_value_without_fetching(#[case] seconds: Option<u64>) {
            let cache = ExpiringCache::new(MARGIN);
            let stored = Value {
                name: "stored",
                expires_at: seconds.map(|s| SystemTime::now() + Duration::from_secs(s)),
            };
            store(&cache, "key", stored.clone()).await;
            let fetches = AtomicUsize::new(0);

            let result = cache
                .get_or_fetch(&"key", |_| async {
                    fetches.fetch_add(1, Ordering::SeqCst);
                    Ok::<_, ()>(expiring_in("fetched", 3600))
                })
                .await;

            assert_that!(
                (result, fetches.load(Ordering::SeqCst)),
                eq(&(Ok(stored), 0))
            );
        }

        #[tokio::test]
        async fn test_fetches_with_the_previous_value_inside_the_margin() {
            let cache = ExpiringCache::new(MARGIN);
            store(&cache, "key", expiring_in("stored", 179)).await;
            let mut previous = None;

            let result = cache
                .get_or_fetch(&"key", |value| {
                    previous = value.map(|v: Value| v.name);
                    async { Ok::<_, ()>(expiring_in("fetched", 3600)) }
                })
                .await;

            assert_that!(
                (result.map(|value| value.name), previous),
                eq((Ok("fetched"), Some("stored")))
            );
        }

        #[tokio::test]
        async fn test_keeps_the_previous_value_when_a_fetch_fails() {
            let cache = ExpiringCache::new(MARGIN);
            store(&cache, "key", expiring_in("stored", 0)).await;

            let failed = cache
                .get_or_fetch(&"key", |_| async { Err::<Value, _>("refused") })
                .await;
            let mut previous = None;
            cache
                .get_or_fetch(&"key", |value| {
                    previous = value.map(|v: Value| v.name);
                    async { Ok::<_, ()>(expiring_in("fetched", 3600)) }
                })
                .await
                .expect("fetched");

            assert_that!((failed, previous), eq(&(Err("refused"), Some("stored"))));
        }

        #[tokio::test]
        async fn test_runs_one_fetch_for_concurrent_callers_of_a_key() {
            let cache = ExpiringCache::new(MARGIN);
            let fetches = AtomicUsize::new(0);
            let fetch = |_| async {
                fetches.fetch_add(1, Ordering::SeqCst);
                tokio::task::yield_now().await;
                Ok::<_, ()>(expiring_in("fetched", 3600))
            };

            let (first, second) = tokio::join!(
                cache.get_or_fetch(&"key", fetch),
                cache.get_or_fetch(&"key", fetch)
            );

            assert_that!(
                (
                    first.map(|value| value.name),
                    second.map(|value| value.name),
                    fetches.load(Ordering::SeqCst)
                ),
                eq((Ok("fetched"), Ok("fetched"), 1))
            );
        }

        #[tokio::test]
        async fn test_keeps_a_separate_value_per_key() {
            let cache = ExpiringCache::new(MARGIN);
            store(&cache, "first", expiring_in("first value", 3600)).await;

            let result = cache
                .get_or_fetch(&"second", |_| async {
                    Ok::<_, ()>(expiring_in("second value", 3600))
                })
                .await;

            assert_that!(result.map(|value| value.name), eq(Ok("second value")));
        }
    }
}
