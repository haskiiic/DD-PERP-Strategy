use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::thread::{self, JoinHandle};
use thiserror::Error;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ThreadRole {
    MarketDataIngress,
    OrderBookBuilder,
    Strategy,
    Execution,
    Risk,
    Observability,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeAffinityConfig {
    pub market_data_ingress_core: Option<usize>,
    pub orderbook_builder_core: Option<usize>,
    pub strategy_core: Option<usize>,
    pub execution_core: Option<usize>,
    pub risk_core: Option<usize>,
    pub observability_core: Option<usize>,
}

impl RuntimeAffinityConfig {
    pub fn core_for(&self, role: ThreadRole) -> Option<usize> {
        match role {
            ThreadRole::MarketDataIngress => self.market_data_ingress_core,
            ThreadRole::OrderBookBuilder => self.orderbook_builder_core,
            ThreadRole::Strategy => self.strategy_core,
            ThreadRole::Execution => self.execution_core,
            ThreadRole::Risk => self.risk_core,
            ThreadRole::Observability => self.observability_core,
        }
    }

    pub fn assignments(&self) -> impl Iterator<Item = (ThreadRole, usize)> + '_ {
        [
            ThreadRole::MarketDataIngress,
            ThreadRole::OrderBookBuilder,
            ThreadRole::Strategy,
            ThreadRole::Execution,
            ThreadRole::Risk,
            ThreadRole::Observability,
        ]
        .into_iter()
        .filter_map(|role| self.core_for(role).map(|core| (role, core)))
    }
}

#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum RuntimeError {
    #[error("core {core} assigned to {role:?} is not online")]
    CoreNotOnline { role: ThreadRole, core: usize },
    #[error("cores must be unique for latency-critical roles: duplicate core {core}")]
    DuplicateCore { core: usize },
    #[error("operating system did not expose core affinity ids")]
    CoreIdsUnavailable,
    #[error("failed to pin current thread to core {0}")]
    PinFailed(usize),
}

#[derive(Debug)]
pub struct CoreAffinityManager {
    config: RuntimeAffinityConfig,
    online_cores: BTreeSet<usize>,
}

impl CoreAffinityManager {
    pub fn new(config: RuntimeAffinityConfig) -> Result<Self, RuntimeError> {
        let core_ids = core_affinity::get_core_ids().ok_or(RuntimeError::CoreIdsUnavailable)?;
        let online_cores: BTreeSet<usize> = core_ids.into_iter().map(|core| core.id).collect();
        Self::with_online_cores(config, online_cores)
    }

    pub fn with_online_cores(
        config: RuntimeAffinityConfig,
        online_cores: BTreeSet<usize>,
    ) -> Result<Self, RuntimeError> {
        let mut seen = BTreeSet::new();
        for (role, core) in config.assignments() {
            if !online_cores.contains(&core) {
                return Err(RuntimeError::CoreNotOnline { role, core });
            }
            if !seen.insert(core) {
                return Err(RuntimeError::DuplicateCore { core });
            }
        }
        Ok(Self {
            config,
            online_cores,
        })
    }

    pub fn config(&self) -> RuntimeAffinityConfig {
        self.config
    }

    pub fn online_core_count(&self) -> usize {
        self.online_cores.len()
    }

    pub fn pin_current_thread(&self, role: ThreadRole) -> Result<Option<usize>, RuntimeError> {
        let Some(core) = self.config.core_for(role) else {
            return Ok(None);
        };
        pin_current_thread_to_core(core)?;
        Ok(Some(core))
    }
}

pub fn pin_current_thread_to_core(core: usize) -> Result<(), RuntimeError> {
    if core_affinity::set_for_current(core_affinity::CoreId { id: core }) {
        Ok(())
    } else {
        Err(RuntimeError::PinFailed(core))
    }
}

/// Spawns a std thread and pins it before entering the workload. Tokio worker
/// threads should instead be pinned by the runtime builder/executor owner;
/// this helper is intended for dedicated ingress/egress threads.
pub fn spawn_pinned_thread<F, T>(
    name: impl Into<String>,
    core: usize,
    workload: F,
) -> std::io::Result<JoinHandle<Result<T, RuntimeError>>>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    thread::Builder::new().name(name.into()).spawn(move || {
        pin_current_thread_to_core(core)?;
        Ok(workload())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(a: usize, b: usize) -> RuntimeAffinityConfig {
        RuntimeAffinityConfig {
            market_data_ingress_core: Some(a),
            orderbook_builder_core: Some(b),
            strategy_core: None,
            execution_core: None,
            risk_core: None,
            observability_core: None,
        }
    }

    #[test]
    fn validates_unique_online_core_assignments() {
        let manager =
            CoreAffinityManager::with_online_cores(config(2, 3), BTreeSet::from([0, 1, 2, 3]))
                .unwrap();
        assert_eq!(manager.online_core_count(), 4);
        assert_eq!(
            manager.config().core_for(ThreadRole::MarketDataIngress),
            Some(2)
        );
    }

    #[test]
    fn rejects_duplicate_latency_critical_cores() {
        let err =
            CoreAffinityManager::with_online_cores(config(2, 2), BTreeSet::from([0, 1, 2, 3]))
                .unwrap_err();
        assert_eq!(err, RuntimeError::DuplicateCore { core: 2 });
    }

    #[test]
    fn rejects_offline_core() {
        let err =
            CoreAffinityManager::with_online_cores(config(2, 9), BTreeSet::from([0, 1, 2, 3]))
                .unwrap_err();
        assert_eq!(
            err,
            RuntimeError::CoreNotOnline {
                role: ThreadRole::OrderBookBuilder,
                core: 9,
            }
        );
    }
}
