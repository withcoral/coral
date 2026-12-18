//! Transitions on a Provider Setup held by the caller's transaction.
//! Configuration confirmation and Publication each have their own revision
//! and replay checks. Neither can be expressed as a state change alone.
use coral_db::{Transaction, UnixNanos};

use crate::{Error, ProviderSetup, ProviderSetupState, repository};

impl ProviderSetup {
    /// A retry with a borrowed Account can already be awaiting discovery.
    /// The caller checks the credential and its generation under the same hold.
    pub(super) async fn begin_discovery(&self, tx: &mut Transaction<'_>) -> Result<(), Error> {
        match self.state() {
            ProviderSetupState::AwaitingDiscovery => return Ok(()),
            ProviderSetupState::AwaitingAuthorization => {}
            _ => return Err(Error::ProviderSetupNotApplicable),
        }
        if !repository::transition_setup(tx, self, &ProviderSetupState::AwaitingDiscovery).await? {
            return Err(Error::ProviderSetupNotApplicable);
        }
        Ok(())
    }

    pub(super) async fn expire_if_due(
        &self,
        tx: &mut Transaction<'_>,
        now: UnixNanos,
    ) -> Result<bool, Error> {
        if !self.state().is_open() || !self.is_past_deadline(now) {
            return Ok(false);
        }
        repository::transition_setup(tx, self, &ProviderSetupState::Expired).await
    }

    /// The caller settles deadlines first, so cancellation cannot overwrite expiry.
    pub(super) async fn cancel_if_open(&self, tx: &mut Transaction<'_>) -> Result<bool, Error> {
        if !self.state().is_open() {
            return Ok(false);
        }
        repository::transition_setup(tx, self, &ProviderSetupState::Canceled).await
    }
}
