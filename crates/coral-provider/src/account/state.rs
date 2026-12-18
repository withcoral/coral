//! Account connection, refresh claims and Account Authorization. Only a
//! connected Account carries usable material. Only a successful Authorization
//! names a connected Account.
use std::collections::BTreeMap;

use coral_catalog::ProviderCredentialContract;
use coral_db::UnixNanos;
use coral_workspace::{UserId, WorkspaceId};

use super::intent::{AuthorizationIntent, Caller};
use super::management::AccountScope;
use super::{Authorization, AuthorizationId, AuthorizationState, CredentialEvidence};
use super::{ProviderAccountId, RetainedAccountFact};
use crate::{Error, ProviderId};

/// Exclusive refresh-token exchange claim on a connected Account.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum RefreshLease {
    /// No refresh claim is held.
    Idle,
    /// One caller claimed a refresh exchange; `deadline` bounds how long others wait.
    Claimed {
        attempt_id: String,
        deadline: Option<UnixNanos>,
    },
}

impl RefreshLease {
    pub(super) const fn is_claimed(&self) -> bool {
        matches!(self, Self::Claimed { .. })
    }

    /// Evaluates refresh-claim contention and lease expiry against `now` without I/O.
    pub(super) fn decide(
        &self,
        material_revision: &str,
        now: UnixNanos,
        observed: Option<&PendingRefresh>,
    ) -> RefreshDecision {
        if observed.is_some_and(|claim| {
            claim.material_revision == material_revision
                && self.attempt_id() != Some(claim.attempt_id.as_str())
        }) {
            return RefreshDecision::ObservedClaimFailed;
        }
        match self {
            RefreshLease::Idle => RefreshDecision::OpenMaterial,
            RefreshLease::Claimed {
                attempt_id,
                deadline,
            } => {
                if deadline.is_some_and(|deadline| now < deadline) {
                    RefreshDecision::WaitForClaim(PendingRefresh {
                        attempt_id: attempt_id.clone(),
                        material_revision: material_revision.to_owned(),
                    })
                } else {
                    RefreshDecision::ClaimExpired {
                        attempt_id: attempt_id.clone(),
                    }
                }
            }
        }
    }

    fn attempt_id(&self) -> Option<&str> {
        match self {
            Self::Idle => None,
            Self::Claimed { attempt_id, .. } => Some(attempt_id),
        }
    }
}

/// Contention tracking for an in-flight refresh observed by a waiting caller.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PendingRefresh {
    pub(super) attempt_id: String,
    pub(super) material_revision: String,
}

/// Pure refresh-claim decision for a connected Account before opening sealed material.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum RefreshDecision {
    /// A previously observed refresh released its claim without advancing `material_revision`.
    ObservedClaimFailed,
    /// Another caller holds a live refresh claim; wait for its completion.
    WaitForClaim(PendingRefresh),
    /// A refresh claim outlived its deadline; mark the Account as requiring reconnect.
    ClaimExpired { attempt_id: String },
    /// No active claim blocks opening the sealed material.
    OpenMaterial,
}

/// Connected Account carrying non-empty sealed credentials, optional Secret References,
/// and optional refresh state.
pub(super) struct ConnectedAccount {
    pub(super) contract: ProviderCredentialContract,
    pub(super) encrypted_credentials: String,
    /// The Secret References stored for this Account's fields, decoded only at dispatch.
    pub(super) secret_references: Option<super::repository::StoredReferences>,
    /// When the sealed OAuth access token expires, beside the material.
    pub(super) token_expires_at: Option<UnixNanos>,
    pub(super) refresh: RefreshLease,
}

impl ConnectedAccount {
    pub(super) const fn retained_fact(&self) -> RetainedAccountFact {
        RetainedAccountFact {
            refresh_claimed: self.refresh.is_claimed(),
            token_expires_at: self.token_expires_at,
        }
    }
}

/// Durable connection lifecycle of a Provider Account row.
pub(super) enum LoadedAccountState {
    /// Scrubbed tombstone or newly allocated placeholder (`encrypted_credentials == ""`).
    Disconnected,
    /// Retained sealed record that suffered a permanent refresh failure or lapsed claim.
    RequiresAuthorization,
    /// Active connected Account eligible for dispatch when its contract matches.
    Connected(Box<ConnectedAccount>),
}

/// Decoded current Provider Account (`retired = 0`).
pub(super) struct LoadedAccount {
    pub(super) id: ProviderAccountId,
    pub(super) provider_id: ProviderId,
    pub(super) workspace_id: WorkspaceId,
    pub(super) caller: Option<Caller>,
    pub(super) material_revision: String,
    pub(super) authorization_version: String,
    pub(super) state: LoadedAccountState,
}

impl LoadedAccount {
    pub(super) const fn is_disconnected(&self) -> bool {
        matches!(self.state, LoadedAccountState::Disconnected)
    }

    pub(super) fn requires_authorization_for(&self, contract: &ProviderCredentialContract) -> bool {
        match &self.state {
            LoadedAccountState::Disconnected | LoadedAccountState::RequiresAuthorization => true,
            LoadedAccountState::Connected(connected) => &connected.contract != contract,
        }
    }

    pub(super) fn user_id(&self) -> Option<&UserId> {
        match &self.caller {
            Some(Caller::User(user)) => Some(user),
            Some(Caller::Agent(_)) | None => None,
        }
    }

    /// A retained Invocation must still name this exact authorization and contract.
    pub(super) fn retained(
        &self,
        evidence: &CredentialEvidence,
    ) -> Result<&ConnectedAccount, Error> {
        match &self.state {
            LoadedAccountState::Connected(connected)
                if self.id == evidence.account_id
                    && self.authorization_version == evidence.authorization_version
                    && connected.contract == *evidence.contract =>
            {
                Ok(connected)
            }
            _ => Err(Error::AccountRequired),
        }
    }
}

/// The input awaited by a pending Account Authorization.
pub(super) enum PendingAuthorizationFlow {
    /// Waiting for direct secret or Secret Reference submission.
    CredentialSubmission,
    /// Waiting for an OAuth 2.0 authorization-code browser callback.
    OAuthCode {
        authorization_url: String,
        sealed_flow: String,
    },
    /// Device authorization created; worker has not yet persisted upstream device codes.
    DeviceAwaitingCode,
    /// Upstream device code issued; worker is polling the token endpoint.
    DevicePolling {
        verification_uri: String,
        user_code: String,
        sealed_flow: String,
    },
}

/// Non-success terminal outcome of an Account Authorization.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TerminatedAuthorization {
    Failed,
    Canceled,
    Expired,
}

impl TerminatedAuthorization {
    pub(super) const fn as_state(self) -> AuthorizationState {
        match self {
            Self::Failed => AuthorizationState::Failed,
            Self::Canceled => AuthorizationState::Canceled,
            Self::Expired => AuthorizationState::Expired,
        }
    }
}

/// Each phase carries the material needed for the next step or the final result.
pub(super) enum AuthorizationPhase {
    Pending(PendingAuthorizationFlow),
    ExchangingCode,
    /// The device token is durable so a restarted worker can finish connecting.
    DeviceTokenStaged {
        user_code: Option<String>,
        sealed_token: String,
    },
    Succeeded {
        account_id: ProviderAccountId,
        granted_scope: String,
        automatic_refresh: Option<bool>,
    },
    Ended {
        outcome: TerminatedAuthorization,
        failure_code: Option<String>,
    },
}

impl AuthorizationPhase {
    pub(super) const fn state(&self) -> AuthorizationState {
        match self {
            Self::Pending(_) => AuthorizationState::Pending,
            Self::ExchangingCode | Self::DeviceTokenStaged { .. } => AuthorizationState::Exchanging,
            Self::Succeeded { .. } => AuthorizationState::Succeeded,
            Self::Ended { outcome, .. } => outcome.as_state(),
        }
    }
}

/// Decoded durable Provider Account Authorization workflow.
pub(super) struct LoadedAuthorization {
    pub(super) id: AuthorizationId,
    pub(super) provider_id: ProviderId,
    pub(super) actor_user_id: UserId,
    pub(super) contract: ProviderCredentialContract,
    pub(super) expires_at: UnixNanos,
    pub(super) intent: AuthorizationIntent,
    pub(super) phase: AuthorizationPhase,
}

impl LoadedAuthorization {
    pub(super) const fn state(&self) -> AuthorizationState {
        self.phase.state()
    }

    pub(super) const fn is_open(&self) -> bool {
        matches!(
            self.state(),
            AuthorizationState::Pending | AuthorizationState::Exchanging
        )
    }

    pub(super) fn is_user_caller(&self) -> bool {
        self.intent.is_user()
    }

    /// Pending consent or device verification URL eligible for screening on `get_authorization`.
    pub(super) fn pending_consent_url(&self) -> Option<&str> {
        match &self.phase {
            AuthorizationPhase::Pending(
                PendingAuthorizationFlow::OAuthCode {
                    authorization_url: url,
                    ..
                }
                | PendingAuthorizationFlow::DevicePolling {
                    verification_uri: url,
                    ..
                },
            ) => Some(url),
            _ => None,
        }
    }

    pub(super) fn transition_succeeded(
        &mut self,
        account_id: ProviderAccountId,
        granted_scope: String,
        automatic_refresh: Option<bool>,
    ) {
        self.phase = AuthorizationPhase::Succeeded {
            account_id,
            granted_scope,
            automatic_refresh,
        };
    }

    pub(super) fn transition_terminated(
        &mut self,
        outcome: TerminatedAuthorization,
        failure_code: Option<&str>,
    ) {
        self.phase = AuthorizationPhase::Ended {
            outcome,
            failure_code: failure_code.map(str::to_owned),
        };
    }

    pub(super) fn view(&self) -> Authorization {
        let user_code = match &self.phase {
            AuthorizationPhase::Pending(PendingAuthorizationFlow::DevicePolling {
                user_code,
                ..
            }) => Some(user_code.clone()),
            AuthorizationPhase::Pending(PendingAuthorizationFlow::DeviceAwaitingCode) => {
                Some(String::new())
            }
            AuthorizationPhase::DeviceTokenStaged { user_code, .. } => {
                Some(user_code.clone().unwrap_or_default())
            }
            _ => None,
        };
        let (account_id, granted_scope, automatic_refresh) = match &self.phase {
            AuthorizationPhase::Succeeded {
                account_id,
                granted_scope,
                automatic_refresh,
            } => (Some(*account_id), granted_scope.clone(), *automatic_refresh),
            _ => (None, String::new(), None),
        };
        let failure_code = match &self.phase {
            AuthorizationPhase::Ended { failure_code, .. } => failure_code.clone(),
            _ => None,
        };
        Authorization {
            user_code,
            provider_id: self.provider_id.clone(),
            scope: match self.intent.caller() {
                Some(Caller::Agent(agent)) => AccountScope::Agent(agent),
                Some(Caller::User(_)) => AccountScope::User,
                None => AccountScope::Shared,
            },
            automatic_refresh,
            id: self.id,
            state: self.state(),
            account_id,
            // Projection alone grants no navigation authority. Only the checked
            // issuance path may populate this field after releasing persistence.
            authorization_url: None,
            consent_rejected: false,
            expires_at: self.expires_at,
            failure_code,
            granted_scope,
            credential_fields: self
                .contract
                .authentication()
                .credential_prompts(&BTreeMap::new()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn refresh_decision_covers_idle_contended_failed_and_expired_leases() {
        let observed = PendingRefresh {
            attempt_id: "attempt-1".into(),
            material_revision: "rev-1".into(),
        };
        let claimed = |id: &str, deadline: Option<i64>| RefreshLease::Claimed {
            attempt_id: id.into(),
            deadline: deadline.map(UnixNanos::new),
        };
        let cases = [
            (
                "idle",
                RefreshLease::Idle,
                100,
                None,
                RefreshDecision::OpenMaterial,
            ),
            (
                "live claim",
                claimed("attempt-1", Some(200)),
                100,
                None,
                RefreshDecision::WaitForClaim(observed.clone()),
            ),
            (
                "expired claim",
                claimed("attempt-1", Some(100)),
                100,
                None,
                RefreshDecision::ClaimExpired {
                    attempt_id: "attempt-1".into(),
                },
            ),
            (
                "claim missing deadline",
                claimed("attempt-1", None),
                100,
                None,
                RefreshDecision::ClaimExpired {
                    attempt_id: "attempt-1".into(),
                },
            ),
            (
                "observed released without revision advance",
                RefreshLease::Idle,
                100,
                Some(&observed),
                RefreshDecision::ObservedClaimFailed,
            ),
            (
                "observed still running",
                claimed("attempt-1", Some(200)),
                100,
                Some(&observed),
                RefreshDecision::WaitForClaim(observed.clone()),
            ),
        ];
        for (label, lease, now, seen, expected) in cases {
            assert_eq!(
                lease.decide("rev-1", UnixNanos::new(now), seen),
                expected,
                "{label}"
            );
        }
    }
}
