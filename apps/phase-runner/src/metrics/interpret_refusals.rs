//! ENSv1→ENSv2 migration boundaries Interpret kept as candidates because a check refused their
//! activation, counted from each committed Interpret batch.
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, PoisonError},
};

use anyhow::Result;
use bigname_metrics::{IntCounterVec, MetricsRegistry};

type Totals = BTreeMap<(String, String), u64>;

/// Running totals by chain and refusing clause, which the Interpret phase adds to.
#[derive(Clone, Default)]
pub(super) struct ActivationRefusalTotals {
    totals: Arc<Mutex<Totals>>,
}

impl ActivationRefusalTotals {
    pub(super) fn record(&self, chain: &str, refusals: &BTreeMap<String, u64>) {
        if refusals.is_empty() {
            return;
        }
        let mut totals = self.totals.lock().unwrap_or_else(PoisonError::into_inner);
        for (clause, count) in refusals {
            *totals
                .entry((chain.to_owned(), clause.clone()))
                .or_default() += count;
        }
    }

    pub(super) fn snapshot(&self) -> Totals {
        self.totals
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

#[derive(Clone)]
pub(super) struct ActivationRefusalCounters {
    refusals: IntCounterVec,
}

impl ActivationRefusalCounters {
    pub(super) fn new(registry: &MetricsRegistry) -> Result<Self> {
        Ok(Self {
            refusals: registry.int_counter_vec(
                "phase_runner_interpret_migration_activation_refusals_total",
                "ENSv1->ENSv2 migration boundaries that committed Interpret batches kept as \
                 candidates, by the check that refused activation. A retried batch or a redo \
                 counts its refusals again.",
                &["chain", "clause"],
            )?,
        })
    }

    pub(super) fn apply(&self, totals: Totals) {
        for ((chain, clause), total) in totals {
            let counter = self
                .refusals
                .with_label_values(&[chain.as_str(), clause.as_str()]);
            counter.inc_by(total.saturating_sub(counter.get()));
        }
    }
}
