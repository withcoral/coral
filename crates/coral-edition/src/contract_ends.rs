//! The saved end of each Marketplace Agreement that sets the Edition.

use std::sync::Arc;
use std::time::Duration;

use coral_db::{Database, UnixNanos};

mod repository;

/// How often a running Coral checks the Marketplace Agreement it started on
/// again. Each Coral Instance tries on this cadence, and one of them checks.
pub const AGREEMENT_RECHECK_INTERVAL: Duration = Duration::from_hours(1);

/// How long a claim of a check holds. It is shorter than
/// [`AGREEMENT_RECHECK_INTERVAL`], so that the Coral Instance that checked
/// last hour finds its own claim lapsed when its next pass comes, though the
/// pass's timer and the clock drift apart.
const CLAIM_LENGTH: Duration = AGREEMENT_RECHECK_INTERVAL.saturating_sub(Duration::from_mins(5));

/// The end of each Marketplace Agreement, as a check last read it from the
/// marketplace. Every Coral Instance shares it, so one that cannot reach the
/// marketplace still starts on the end another Coral Instance saved. It also
/// holds the claim on each contract's next check.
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

    /// Claims the check of `contract` due at `now`, so that one Coral
    /// Instance calls the marketplace in each period. `true` when this
    /// caller holds the claim, until it lapses: no other Coral Instance, and
    /// not this one, may claim the contract again before then. A claim holds
    /// no lock while the check runs.
    ///
    /// # Errors
    ///
    /// Returns the database's error.
    pub async fn claim_check(
        &self,
        contract: &ContractKey,
        now: UnixNanos,
    ) -> Result<bool, coral_db::Error> {
        let next = now.saturating_add(CLAIM_LENGTH);
        repository::claim_check(&self.database, contract.as_str(), now, next).await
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
