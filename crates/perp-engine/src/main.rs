use perp_execution::AtomicExecutionConfig;
use perp_market_data::{MarketDataEvent, OrderBookAssembler};
use perp_risk::MarginGuardConfig;
use tokio::sync::mpsc;

#[derive(Clone, Copy, Debug)]
pub struct EngineConfig {
    pub execution: AtomicExecutionConfig,
    pub margin_guard: MarginGuardConfig,
    pub market_data_channel_capacity: usize,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            execution: AtomicExecutionConfig::default(),
            margin_guard: MarginGuardConfig::default(),
            market_data_channel_capacity: 4096,
        }
    }
}

pub struct Engine {
    books: OrderBookAssembler,
    market_data_tx: mpsc::Sender<MarketDataEvent>,
}

impl Engine {
    pub fn new(config: EngineConfig) -> (Self, mpsc::Receiver<MarketDataEvent>) {
        let (market_data_tx, market_data_rx) = mpsc::channel(config.market_data_channel_capacity);
        (
            Self {
                books: OrderBookAssembler::new(),
                market_data_tx,
            },
            market_data_rx,
        )
    }

    pub fn market_data_sender(&self) -> mpsc::Sender<MarketDataEvent> {
        self.market_data_tx.clone()
    }

    pub fn apply_market_data(&mut self, event: &MarketDataEvent) {
        if let Err(err) = self.books.apply(event) {
            tracing::warn!(error = %err, "market data event rejected");
        }
    }
}

#[tokio::main]
async fn main() {
    let (mut engine, mut market_data_rx) = Engine::new(EngineConfig::default());
    println!("perp-carry-engine skeleton started; waiting for venue adapters");

    while let Some(event) = market_data_rx.recv().await {
        engine.apply_market_data(&event);
    }
}
