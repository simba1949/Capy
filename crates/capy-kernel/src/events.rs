use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum KernelEvent {
    ConfigReloaded {
        at: DateTime<Utc>,
        providers: usize,
        models: usize,
    },
    PluginStateChanged {
        plugin_id: String,
        state: String,
        at: DateTime<Utc>,
    },
    RouteEvicted {
        plugin_id: String,
        reason: String,
        at: DateTime<Utc>,
    },
    BudgetWarning {
        subscription_id: String,
        spend_usd: f64,
        limit_usd: f64,
        period: String,
        at: DateTime<Utc>,
    },
    QuotaExhausted {
        subscription_id: String,
        reset_at: Option<DateTime<Utc>>,
        at: DateTime<Utc>,
    },
    CapabilityDegraded {
        request_id: String,
        model: String,
        reasons: Vec<String>,
        at: DateTime<Utc>,
    },
}

#[derive(Clone)]
pub struct EventBus {
    tx: broadcast::Sender<KernelEvent>,
}

impl EventBus {
    pub fn new(capacity: usize) -> Self {
        let (tx, _) = broadcast::channel(capacity.max(16));
        Self { tx }
    }

    pub fn publish(&self, event: KernelEvent) {
        let _ = self.tx.send(event);
    }

    pub fn subscribe(&self) -> broadcast::Receiver<KernelEvent> {
        self.tx.subscribe()
    }
}

impl Default for EventBus {
    fn default() -> Self {
        Self::new(256)
    }
}
