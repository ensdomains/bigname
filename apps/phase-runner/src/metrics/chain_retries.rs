//! How many times in a row the supervisor has run each chain again after a retryable error.
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use anyhow::Result;
use bigname_metrics::{IntGaugeVec, MetricsRegistry};

#[derive(Clone, Default)]
pub(super) struct ChainRetryCounts {
    inner: Arc<Mutex<BTreeMap<String, i64>>>,
}

impl ChainRetryCounts {
    pub(super) fn seed(&self, chain: &str) {
        self.update(chain, |count| count);
    }

    pub(super) fn increment(&self, chain: &str) {
        self.update(chain, |count| count.saturating_add(1));
    }

    pub(super) fn reset(&self, chain: &str) {
        self.update(chain, |_| 0);
    }

    fn update(&self, chain: &str, next: impl FnOnce(i64) -> i64) {
        let mut counts = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let count = counts.entry(chain.to_owned()).or_default();
        *count = next(*count);
    }

    fn snapshot(&self) -> BTreeMap<String, i64> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }
}

#[derive(Clone)]
pub(super) struct ChainRetryGauge {
    retries: IntGaugeVec,
}

impl ChainRetryGauge {
    pub(super) fn new(registry: &MetricsRegistry) -> Result<Self> {
        Ok(Self {
            retries: registry.int_gauge_vec(
                "phase_runner_chain_consecutive_retries",
                "Times in a row the supervisor ran the chain again after a retryable error, since \
                 the chain last completed a Live round. 0 once the chain has stopped.",
                &["chain"],
            )?,
        })
    }

    pub(super) fn apply(&self, counts: &ChainRetryCounts) {
        for (chain, count) in counts.snapshot() {
            self.retries.with_label_values(&[&chain]).set(count);
        }
    }
}
