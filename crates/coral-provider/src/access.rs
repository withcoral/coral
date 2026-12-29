//! Minimal Provider authority snapshots for retained Invocation evidence.
//! Publication creates one Provider; these projections have no independent lifecycle.
use coral_catalog::AuthoredToolKind;
use coral_workspace::WorkspaceId;

use coral_db::Transaction;

use crate::{CoralDefinedProvider, Error, ProviderId};
mod inspection;
mod repository;
pub use inspection::{
    AgentAccountUse, AgentProviderInspection, ProviderBlocker, ProviderReadiness,
    inspect_agent_providers_in_transaction, inspect_provider_readiness_in_transaction,
};
pub(crate) use repository::{ProviderAccessRow, exact_in_transaction, provider_id_in_transaction};
#[cfg(test)]
mod tests;

/// Immutable, Workspace-unique JavaScript path under which one Provider's
/// Tools are called. The Built-in Call Root `coral` holds every other one,
/// but it owns only a single segment that no other member of `coral` takes
/// (see [`coral_catalog::NON_TOOL_ROOT_MEMBERS`]), so at most one Call Root
/// owns a Call Path.
///
/// Each kind of Provider is one variant. A rule that depends on the kind
/// matches on it, so a new kind must be decided at every such rule.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ProviderCallRoot {
    /// `coral.providers.<namespace>`: a Provider an Owner adds.
    Owner(ProviderNamespace),
    /// A Provider Coral defines in every Workspace: `coral`, `coral.private`,
    /// or `coral.shared`.
    CoralDefined(CoralDefinedProvider),
}

/// The short name an Owner gives a Provider: a non-reserved safe ASCII
/// JavaScript identifier of at most 128 bytes.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ProviderNamespace {
    /// The complete Call Root, so [`ProviderCallRoot::as_str`] can borrow it.
    call_root: String,
}

/// The Call Root of every Workspace's Built-in Provider.
const BUILTIN_ROOT: &str = "coral";
/// The Call Root of every Workspace's Private Provider.
const PRIVATE_ROOT: &str = AuthoredToolKind::Private.call_root();
/// The Call Root of every Workspace's Shared Provider.
const SHARED_ROOT: &str = AuthoredToolKind::Shared.call_root();
/// The prefix of every Owner-added Provider's Call Root.
const OWNER_ROOT_PREFIX: &str = "coral.providers.";

impl ProviderNamespace {
    /// Validates one Provider Namespace.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidInput`] for an invalid or unsafe namespace.
    pub fn parse(value: &str) -> Result<Self, Error> {
        if !coral_catalog::provider_namespace_is_valid(value) {
            return Err(Error::InvalidInput(
                "Provider Namespace must be a non-reserved safe ASCII JavaScript identifier of at most 128 bytes"
                    .to_string(),
            ));
        }
        Ok(Self {
            call_root: format!("{OWNER_ROOT_PREFIX}{value}"),
        })
    }

    /// Returns the namespace.
    #[must_use]
    pub fn as_str(&self) -> &str {
        self.call_root
            .strip_prefix(OWNER_ROOT_PREFIX)
            .unwrap_or(&self.call_root)
    }
}

impl ProviderCallRoot {
    /// `coral`: the Workspace's Built-in Provider, which Coral defines. Its
    /// Tools sit directly on `coral`, beside `emit` and `ToolError`.
    pub const BUILTIN: Self = Self::CoralDefined(CoralDefinedProvider::Builtin);
    /// `coral.private`: the Workspace's Private Provider, whose Tools are
    /// each Principal's own Private Tools.
    pub const PRIVATE: Self = Self::CoralDefined(CoralDefinedProvider::Private);
    /// `coral.shared`: the Workspace's Shared Provider, whose Tools are
    /// the Shared Tools its Owners published.
    pub const SHARED: Self = Self::CoralDefined(CoralDefinedProvider::Shared);

    /// Validates one Call Root: `coral.providers.<namespace>`, `coral`,
    /// `coral.private` or `coral.shared`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidInput`] for any other value.
    pub fn parse(value: &str) -> Result<Self, Error> {
        match value {
            BUILTIN_ROOT => return Ok(Self::BUILTIN),
            PRIVATE_ROOT => return Ok(Self::PRIVATE),
            SHARED_ROOT => return Ok(Self::SHARED),
            _ => {}
        }
        value
            .strip_prefix(OWNER_ROOT_PREFIX)
            .and_then(|namespace| ProviderNamespace::parse(namespace).ok())
            .map(Self::Owner)
            .ok_or_else(|| {
                Error::InvalidInput(
                    "Provider Call Root must be coral.providers.<namespace>, with a non-reserved safe ASCII JavaScript identifier of at most 128 bytes, coral, coral.private, or coral.shared"
                        .to_string(),
                )
            })
    }

    /// Splits `call_path` into the Call Root that owns it and the
    /// Tool-relative path under that root, if a valid root owns it.
    ///
    /// Any kind of root can own one. A caller that reads only the Tools a
    /// Provider's Generation holds matches on the root, and leaves the
    /// Private and Shared roots to coral-tools, which keeps their Tools.
    #[must_use]
    pub fn split_call_path(call_path: &str) -> Option<(Self, &str)> {
        if let Some(kind) = AuthoredToolKind::of_call_path(call_path) {
            let relative = kind.relative_path(call_path)?;
            return relative_path_is_valid(relative)
                .then_some((Self::of_authored_tools(kind), relative));
        }
        let members = call_path.strip_prefix(BUILTIN_ROOT)?.strip_prefix('.')?;
        if let Some(owned) = members.strip_prefix("providers.") {
            let (namespace, relative) = owned.split_once('.')?;
            let namespace = ProviderNamespace::parse(namespace).ok()?;
            return relative_path_is_valid(relative).then_some((Self::Owner(namespace), relative));
        }
        let builtin = relative_path_is_valid(members)
            && !members.contains('.')
            && !coral_catalog::NON_TOOL_ROOT_MEMBERS.contains(&members);
        builtin.then_some((Self::BUILTIN, members))
    }

    /// Returns the complete Call Root.
    #[must_use]
    pub fn as_str(&self) -> &str {
        match self {
            Self::Owner(namespace) => &namespace.call_root,
            Self::CoralDefined(CoralDefinedProvider::Builtin) => BUILTIN_ROOT,
            Self::CoralDefined(CoralDefinedProvider::Private) => PRIVATE_ROOT,
            Self::CoralDefined(CoralDefinedProvider::Shared) => SHARED_ROOT,
        }
    }

    /// Returns the namespace an Owner gave the Provider; `None` for a
    /// Provider Coral defines, which has none.
    #[must_use]
    pub const fn namespace(&self) -> Option<&ProviderNamespace> {
        match self {
            Self::Owner(namespace) => Some(namespace),
            Self::CoralDefined(_) => None,
        }
    }

    /// The Call Root of the Workspace's Provider for Tools of `kind`.
    #[must_use]
    pub const fn of_authored_tools(kind: coral_catalog::AuthoredToolKind) -> Self {
        match kind {
            coral_catalog::AuthoredToolKind::Private => Self::PRIVATE,
            coral_catalog::AuthoredToolKind::Shared => Self::SHARED,
        }
    }

    /// The kind of Tool the Provider at this Call Root holds, when Coral
    /// performs its Tools from authored source that coral-tools keeps: the
    /// Private and the Shared Provider. `None` for a Provider whose
    /// Generation holds its Tools.
    #[must_use]
    pub const fn authored_tool_kind(&self) -> Option<coral_catalog::AuthoredToolKind> {
        match self {
            Self::CoralDefined(CoralDefinedProvider::Private) => {
                Some(coral_catalog::AuthoredToolKind::Private)
            }
            Self::CoralDefined(CoralDefinedProvider::Shared) => {
                Some(coral_catalog::AuthoredToolKind::Shared)
            }
            Self::Owner(_) | Self::CoralDefined(CoralDefinedProvider::Builtin) => None,
        }
    }

    /// Whether Coral performs the Provider's Tools from authored source
    /// that coral-tools keeps: the Private and the Shared Provider. Such a
    /// Provider's Generation holds no Tool, and it has no Accounts.
    #[must_use]
    pub const fn performs_code(&self) -> bool {
        self.authored_tool_kind().is_some()
    }

    /// Returns the Call Root's last segment, such as `github` or `coral`, for
    /// search text and labels. No rule reads it.
    #[must_use]
    pub fn name(&self) -> &str {
        let root = self.as_str();
        root.rsplit('.').next().unwrap_or(root)
    }
}

/// Whether `relative` can be a Tool-relative path: no empty or control
/// segment.
fn relative_path_is_valid(relative: &str) -> bool {
    !relative.chars().any(char::is_control)
        && relative.split('.').all(|segment| !segment.is_empty())
}

/// Credential selection configured for one Provider.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum CredentialRoute {
    /// Invocations use no Account.
    None,
    /// The invoking Principal's exact Account.
    Caller,
    /// The Provider's single shared Account.
    Fixed,
}

/// Whether a Credential Route suits a source's credential contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouteFit {
    /// The route sends what the source needs.
    Fits,
    /// The source needs a credential, and the route sends none.
    SourceNeedsCredential,
    /// The source needs no credential, and the route sends one.
    SourceNeedsNoCredential,
}

impl CredentialRoute {
    /// Every route, in the order Reef offers them.
    pub const ALL: [Self; 3] = [Self::None, Self::Caller, Self::Fixed];

    /// Whether this route suits `contract`. Setup publishability, Publication
    /// and Invocation's credential selection all decide by this one rule.
    #[must_use]
    pub fn fits(self, contract: &coral_catalog::ProviderCredentialContract) -> RouteFit {
        let needs_credential = contract != &coral_catalog::ProviderCredentialContract::NONE;
        match (self, needs_credential) {
            (Self::None, true) => RouteFit::SourceNeedsCredential,
            (Self::Fixed | Self::Caller, false) => RouteFit::SourceNeedsNoCredential,
            (Self::None, false) | (Self::Fixed | Self::Caller, true) => RouteFit::Fits,
        }
    }

    /// The routes that suit `contract`, in [`Self::ALL`]'s order.
    #[must_use]
    pub fn fitting(contract: &coral_catalog::ProviderCredentialContract) -> Vec<Self> {
        Self::ALL
            .into_iter()
            .filter(|route| route.fits(contract) == RouteFit::Fits)
            .collect()
    }
}

impl From<coral_catalog::BuiltinCredentialRoute> for CredentialRoute {
    fn from(route: coral_catalog::BuiltinCredentialRoute) -> Self {
        match route {
            coral_catalog::BuiltinCredentialRoute::None => Self::None,
            coral_catalog::BuiltinCredentialRoute::Fixed => Self::Fixed,
            coral_catalog::BuiltinCredentialRoute::Caller => Self::Caller,
        }
    }
}

impl From<CredentialRoute> for coral_catalog::BuiltinCredentialRoute {
    fn from(route: CredentialRoute) -> Self {
        match route {
            CredentialRoute::None => Self::None,
            CredentialRoute::Fixed => Self::Fixed,
            CredentialRoute::Caller => Self::Caller,
        }
    }
}

/// Workspace configuration that exposes one Provider under one Call Root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderAccess {
    id: ProviderId,
    workspace_id: WorkspaceId,
    call_root: ProviderCallRoot,
    credential_route: CredentialRoute,
    version: i64,
}

impl ProviderAccess {
    pub(crate) const fn new(
        id: ProviderId,
        workspace_id: WorkspaceId,
        call_root: ProviderCallRoot,
        credential_route: CredentialRoute,
        version: i64,
    ) -> Self {
        Self {
            id,
            workspace_id,
            call_root,
            credential_route,
            version,
        }
    }

    /// Returns the stable Provider identity.
    #[must_use]
    pub const fn id(&self) -> &ProviderId {
        &self.id
    }

    /// Returns the exact Workspace.
    #[must_use]
    pub const fn workspace_id(&self) -> &WorkspaceId {
        &self.workspace_id
    }

    /// Returns the immutable Call Root.
    #[must_use]
    pub const fn call_root(&self) -> &ProviderCallRoot {
        &self.call_root
    }

    /// Returns the exact credential route.
    #[must_use]
    pub const fn credential_route(&self) -> CredentialRoute {
        self.credential_route
    }

    /// Returns authority-bearing account-setting version evidence.
    #[must_use]
    pub const fn version(&self) -> i64 {
        self.version
    }

    fn with_route_and_version(&self, credential_route: CredentialRoute, version: i64) -> Self {
        Self::new(
            self.id.clone(),
            self.workspace_id.clone(),
            self.call_root.clone(),
            credential_route,
            version,
        )
    }
}

/// Exact retained configuration evidence; callers hold the Provider before checking.
pub(crate) enum RetainedProviderVerification {
    Current,
    RouteChanged,
}

/// Compares the Provider's current access with the access an Invocation
/// retained at admission.
pub(crate) fn verify_retained(
    current: &ProviderAccess,
    retained: &ProviderAccess,
) -> Result<RetainedProviderVerification, Error> {
    if current.credential_route() != retained.credential_route()
        || current.version() != retained.version()
    {
        return Ok(RetainedProviderVerification::RouteChanged);
    }
    if current != retained {
        return Err(Error::CorruptData(
            "Provider immutable configuration changed".to_string(),
        ));
    }
    Ok(RetainedProviderVerification::Current)
}

/// Whether a Provider in the Workspace already uses `call_root`.
pub(crate) async fn call_root_exists(
    transaction: &mut Transaction<'_>,
    workspace_id: &WorkspaceId,
    call_root: &ProviderCallRoot,
) -> Result<bool, Error> {
    repository::call_root_exists(transaction, workspace_id, call_root).await
}

pub(super) enum PreparedProviderAccess {
    Ready(ProviderAccess),
    CallRootConflict,
}

pub(super) async fn prepare(
    transaction: &mut Transaction<'_>,
    workspace_id: &WorkspaceId,
    provider_id: ProviderId,
    call_root: ProviderCallRoot,
    credential_route: CredentialRoute,
) -> Result<PreparedProviderAccess, Error> {
    if repository::call_root_exists(transaction, workspace_id, &call_root).await? {
        return Ok(PreparedProviderAccess::CallRootConflict);
    }
    Ok(PreparedProviderAccess::Ready(ProviderAccess::new(
        provider_id,
        workspace_id.clone(),
        call_root,
        credential_route,
        1,
    )))
}

pub(crate) async fn update_credential_route(
    transaction: &mut Transaction<'_>,
    current: &ProviderAccess,
    credential_route: CredentialRoute,
) -> Result<ProviderAccess, Error> {
    let version = current
        .version()
        .checked_add(1)
        .ok_or(Error::ProviderAccountSettingVersionOverflow)?;
    let updated = current.with_route_and_version(credential_route, version);
    repository::update_credential_route(transaction, current, &updated).await?;
    Ok(updated)
}
