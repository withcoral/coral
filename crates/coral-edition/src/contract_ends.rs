//! The saved end of each Marketplace Agreement that sets the Edition.

use std::sync::Arc;

use coral_db::{Database, UnixNanos};

mod repository;

/// The end of each Marketplace Agreement, as a check last read it from the
/// marketplace. Every Coral Instance shares it, so one that cannot reach the
/// marketplace still starts on the end another Coral Instance saved.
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
    pub async fn read(&self, contract: &ContractKey) -> Result<Option<UnixNanos>, coral_db::Error> {
        let mut tx = self.database.begin_read_snapshot().await?;
        let end = repository::read(&mut tx, contract.as_str()).await?;
        tx.commit().await?;
        Ok(end)
    }

    /// Saves `end` as the end of `contract`, in place of any end saved
    /// before: the marketplace is the record of the agreement.
    ///
    /// # Errors
    ///
    /// Returns the database's error.
    pub async fn save(
        &self,
        contract: &ContractKey,
        end: UnixNanos,
    ) -> Result<(), coral_db::Error> {
        let mut tx = self.database.begin().await?;
        repository::save(&mut tx, contract.as_str(), end).await?;
        tx.commit().await
    }
}

/// The name a Marketplace Agreement's end is saved under: its marketplace,
/// then the listing, such as `aws-marketplace:prod-q653n3a26keu6`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ContractKey(String);

impl ContractKey {
    /// The key of the agreement for `listing` on `marketplace`.
    #[must_use]
    pub fn new(marketplace: &str, listing: &str) -> Self {
        Self(format!("{marketplace}:{listing}"))
    }

    fn as_str(&self) -> &str {
        &self.0
    }
}
