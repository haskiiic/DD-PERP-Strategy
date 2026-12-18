use async_trait::async_trait;
use perp_ledger::AccountSnapshot;

use crate::common::AdapterError;

#[async_trait]
pub trait AccountSnapshotFetcher: Send + Sync {
    async fn fetch_account_snapshots(
        &self,
        symbols: &[String],
    ) -> Result<Vec<AccountSnapshot>, AdapterError>;
}
