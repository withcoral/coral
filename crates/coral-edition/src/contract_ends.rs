//! The saved end of each Marketplace Agreement that sets the Edition.

use std::sync::Arc;

use coral_db::{Database, UnixNanos};

mod repository;

/// The end of each Marketplace Agreement, such as an AWS Marketplace
/// Agreement, as a check last read it from the marketplace. Every Coral
/// Instance shares it, so one that cannot reach the marketplace still starts
/// on the end another saved.
#[derive(Clone)]
pub struct ContractEnds {
    database: Arc<Database>,
}

impl ContractEnds {
    /// The ends saved in `database`.
    #[must_use]
    pub const fn new(database: Arc<Database>) -> Self {
        Self { database }
    }

    /// The saved end of `contract`, or `None` if no check has saved one.
    ///
    /// # Errors
    ///
    /// Returns the database's error.
    pub async fn read(&self, contract: &str) -> Result<Option<UnixNanos>, coral_db::Error> {
        let mut tx = self.database.begin_read_snapshot().await?;
        let end = repository::read(&mut tx, contract).await?;
        tx.commit().await?;
        Ok(end)
    }

    /// Saves `end` as the end of `contract`, read from the marketplace at
    /// `checked_at`, in place of any end saved before: the marketplace is the
    /// record of the contract.
    ///
    /// # Errors
    ///
    /// Returns the database's error.
    pub async fn save(
        &self,
        contract: &str,
        end: UnixNanos,
        checked_at: UnixNanos,
    ) -> Result<(), coral_db::Error> {
        let mut tx = self.database.begin().await?;
        repository::save(&mut tx, contract, end, checked_at).await?;
        tx.commit().await
    }
}
