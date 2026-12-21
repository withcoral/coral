//! Sort orders, filters, and plain-text composite cursors for Workspace and
//! Organization lists (ADR 0037).

use std::collections::HashSet;

use coral_db::PageSize;

use crate::{
    AgentDisplayName, Error, InviteMode, OrganizationRole, PrincipalId, UserId, UserProfile,
    WorkspaceDisplayName, WorkspaceId, WorkspaceRole, WorkspaceState,
};

/// Maximum UTF-8 byte length of a free-text list filter query.
pub const MAX_LIST_QUERY_BYTES: usize = 1024;

/// Validates and normalizes a free-text list filter query: trims surrounding
/// whitespace, rejects NUL bytes and oversized strings, and folds ASCII case.
///
/// # Errors
///
/// Returns [`Error::InvalidInput`] if the trimmed query contains a NUL byte or
/// exceeds [`MAX_LIST_QUERY_BYTES`].
pub fn parse_list_query(raw: &str) -> Result<Option<String>, Error> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.len() > MAX_LIST_QUERY_BYTES || trimmed.contains('\0') {
        return Err(Error::InvalidInput(
            "list filter query is invalid".to_string(),
        ));
    }
    Ok(Some(trimmed.to_ascii_lowercase()))
}

/// How a Member or Owner list orders its rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemberOrder {
    /// Legacy `user_id` byte order, kept for rolling-upgrade callers whose
    /// `order_by` field is unset (ADR 0046).
    UserId,
    /// Named Members A–Z first, then unnamed Members A–Z by email.
    NameAsc,
    /// Named Members Z–A first, then unnamed Members Z–A by email.
    NameDesc,
    /// Email A–Z, empty emails last.
    EmailAsc,
    /// Email Z–A, empty emails last.
    EmailDesc,
    /// Owners first, then Members; ties break by [`Self::NameAsc`].
    RoleAsc,
    /// Members first, then Owners; ties break by [`Self::NameAsc`].
    RoleDesc,
    /// Enabled, Invited, Not joined, Disabled; ties break by [`Self::NameAsc`].
    StateAsc,
    /// Reverse of [`Self::StateAsc`]; ties break by [`Self::NameAsc`].
    StateDesc,
}

/// Effective display state of an Organization Membership.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrganizationMemberState {
    /// Active and joined (or no join step required).
    Enabled,
    /// Enabled Membership still awaiting invitation acceptance.
    Invited,
    /// Enabled Membership with no external identifier when Coral sends no invitation.
    NotJoined,
    /// Suspended by an upstream identity directory.
    Disabled,
}

impl OrganizationMemberState {
    /// Numeric sort rank matching the UI state order.
    #[must_use]
    pub const fn rank(self) -> u8 {
        match self {
            Self::Enabled => 0,
            Self::Invited => 1,
            Self::NotJoined => 2,
            Self::Disabled => 3,
        }
    }

    /// The state assigned to an enabled but unjoined Membership.
    ///
    /// Built-in Sign-in (`CredentialLink`) issues a one-time link, and an
    /// identity-provider deployment with an outbound directory hook
    /// (`can_resend_invitation`) sends an invitation; both classify unjoined
    /// Members as [`Self::Invited`]. Plain identity-provider pre-addition and
    /// `InviteMode::None` send nothing, so unjoined Members classify as
    /// [`Self::NotJoined`].
    #[must_use]
    pub const fn unjoined(invite_mode: InviteMode, can_resend_invitation: bool) -> Self {
        match invite_mode {
            InviteMode::CredentialLink => Self::Invited,
            InviteMode::IdentityProvider if can_resend_invitation => Self::Invited,
            InviteMode::IdentityProvider | InviteMode::None => Self::NotJoined,
        }
    }

    /// Classifies one Organization Membership's state from its disabled flag,
    /// whether the Member has joined, and the deployment's unjoined state.
    #[must_use]
    pub const fn classify(upstream_disabled: bool, joined: bool, unjoined: Self) -> Self {
        if upstream_disabled {
            return Self::Disabled;
        }
        if joined { Self::Enabled } else { unjoined }
    }
}

/// Sort key for a Member's Name column: named rows (`false`) precede unnamed
/// rows (`true`), and unnamed rows sort by their normalized email.
#[must_use]
pub(crate) fn member_name_key(profile: &UserProfile) -> (bool, String) {
    match profile.name.as_deref().filter(|name| !name.is_empty()) {
        Some(name) => (false, name.to_ascii_lowercase()),
        None => (true, member_email_lower(profile)),
    }
}

/// Sort key for a Member's Email column: non-empty emails (`false`) precede
/// empty emails (`true`).
#[must_use]
pub(crate) fn member_email_key(profile: &UserProfile) -> (bool, String) {
    let email = member_email_lower(profile);
    (email.is_empty(), email)
}

fn member_email_lower(profile: &UserProfile) -> String {
    profile
        .email
        .as_deref()
        .map_or_default(crate::profile::email_key)
}

/// Role sort rank: Owners (`0`) precede Members (`1`).
const fn organization_role_rank(role: OrganizationRole) -> u8 {
    match role {
        OrganizationRole::Owner => 0,
        OrganizationRole::Member => 1,
    }
}

/// Role sort rank: Owners (`0`) precede Members (`1`).
const fn workspace_role_rank(role: WorkspaceRole) -> u8 {
    match role {
        WorkspaceRole::Owner => 0,
        WorkspaceRole::Member => 1,
    }
}

/// State sort rank for Workspace Memberships: Enabled (`0`) precedes Disabled (`1`).
const fn workspace_member_state_rank(enabled: bool) -> u8 {
    if enabled { 0 } else { 1 }
}

/// Plain-text continuation cursor for a Member or Owner list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MemberCursor {
    /// Legacy `user_id` cursor.
    UserId(UserId),
    /// Cursor for [`MemberOrder::NameAsc`] and [`MemberOrder::NameDesc`].
    Name {
        /// Whether the row has no display name.
        has_no_name: bool,
        /// Lowercased display name, or lowercased email when unnamed.
        label: String,
        /// Stable tiebreaker identity.
        user_id: UserId,
    },
    /// Cursor for [`MemberOrder::EmailAsc`] and [`MemberOrder::EmailDesc`].
    Email {
        /// Whether the row has no email address.
        has_no_email: bool,
        /// Normalized email address.
        email: String,
        /// Stable tiebreaker identity.
        user_id: UserId,
    },
    /// Cursor for [`MemberOrder::RoleAsc`] and [`MemberOrder::RoleDesc`].
    Role {
        /// `0` for Owner, `1` for Member.
        role_rank: u8,
        /// Name tiebreaker: whether the row has no display name.
        has_no_name: bool,
        /// Name tiebreaker: lowercased name or email.
        label: String,
        /// Stable tiebreaker identity.
        user_id: UserId,
    },
    /// Cursor for [`MemberOrder::StateAsc`] and [`MemberOrder::StateDesc`].
    State {
        /// State rank (`0..=3` for Organization Members, `0..=1` for Workspace Members).
        state_rank: u8,
        /// Name tiebreaker: whether the row has no display name.
        has_no_name: bool,
        /// Name tiebreaker: lowercased name or email.
        label: String,
        /// Stable tiebreaker identity.
        user_id: UserId,
    },
}

impl MemberCursor {
    /// Builds the cursor for one Organization Membership row under `order`.
    #[must_use]
    pub fn for_organization_member(
        order: MemberOrder,
        profile: &UserProfile,
        role: OrganizationRole,
        state: OrganizationMemberState,
    ) -> Self {
        Self::for_ranks(order, profile, organization_role_rank(role), state.rank())
    }

    /// Builds the cursor for one Workspace Membership or Owner row under `order`.
    #[must_use]
    pub fn for_workspace_member(
        order: MemberOrder,
        profile: &UserProfile,
        role: WorkspaceRole,
        enabled: bool,
    ) -> Self {
        Self::for_ranks(
            order,
            profile,
            workspace_role_rank(role),
            workspace_member_state_rank(enabled),
        )
    }

    fn for_ranks(order: MemberOrder, profile: &UserProfile, role_rank: u8, state_rank: u8) -> Self {
        match order {
            MemberOrder::UserId => Self::UserId(profile.user_id.clone()),
            MemberOrder::NameAsc | MemberOrder::NameDesc => {
                let (has_no_name, label) = member_name_key(profile);
                Self::Name {
                    has_no_name,
                    label,
                    user_id: profile.user_id.clone(),
                }
            }
            MemberOrder::EmailAsc | MemberOrder::EmailDesc => {
                let (has_no_email, email) = member_email_key(profile);
                Self::Email {
                    has_no_email,
                    email,
                    user_id: profile.user_id.clone(),
                }
            }
            MemberOrder::RoleAsc | MemberOrder::RoleDesc => {
                let (has_no_name, label) = member_name_key(profile);
                Self::Role {
                    role_rank,
                    has_no_name,
                    label,
                    user_id: profile.user_id.clone(),
                }
            }
            MemberOrder::StateAsc | MemberOrder::StateDesc => {
                let (has_no_name, label) = member_name_key(profile);
                Self::State {
                    state_rank,
                    has_no_name,
                    label,
                    user_id: profile.user_id.clone(),
                }
            }
        }
    }

    /// Serializes the cursor into its canonical plain-text wire form.
    #[must_use]
    pub fn to_cursor(&self) -> String {
        match self {
            Self::UserId(user_id) => user_id.as_str().to_owned(),
            Self::Name {
                has_no_name,
                label,
                user_id,
            } => format!(
                "{}/{}/{}",
                u8::from(*has_no_name),
                encode_len_prefixed(label),
                user_id
            ),
            Self::Email {
                has_no_email,
                email,
                user_id,
            } => format!(
                "{}/{}/{}",
                u8::from(*has_no_email),
                encode_len_prefixed(email),
                user_id
            ),
            Self::Role {
                role_rank,
                has_no_name,
                label,
                user_id,
            } => format!(
                "{}/{}/{}/{}",
                role_rank,
                u8::from(*has_no_name),
                encode_len_prefixed(label),
                user_id
            ),
            Self::State {
                state_rank,
                has_no_name,
                label,
                user_id,
            } => format!(
                "{}/{}/{}/{}",
                state_rank,
                u8::from(*has_no_name),
                encode_len_prefixed(label),
                user_id
            ),
        }
    }

    /// Parses a plain-text cursor for an Organization Memberships query under `order`.
    #[must_use]
    pub fn from_organization_cursor(order: MemberOrder, text: &str) -> Option<Self> {
        Self::from_cursor_with_max_state(order, OrganizationMemberState::Disabled.rank(), text)
    }

    /// Parses a plain-text cursor for a Workspace Memberships or Owners query under `order`.
    #[must_use]
    pub fn from_workspace_cursor(order: MemberOrder, text: &str) -> Option<Self> {
        Self::from_cursor_with_max_state(order, workspace_member_state_rank(false), text)
    }

    fn from_cursor_with_max_state(
        order: MemberOrder,
        max_state_rank: u8,
        text: &str,
    ) -> Option<Self> {
        match order {
            MemberOrder::UserId => UserId::parse(text).ok().map(Self::UserId),
            MemberOrder::NameAsc | MemberOrder::NameDesc => {
                let (flag, rest) = parse_digit_slash(text, 1)?;
                let (label, rest) = parse_len_prefixed_slash(rest)?;
                let user_id = UserId::parse(rest).ok()?;
                Some(Self::Name {
                    has_no_name: flag == 1,
                    label: label.to_owned(),
                    user_id,
                })
            }
            MemberOrder::EmailAsc | MemberOrder::EmailDesc => {
                let (flag, rest) = parse_digit_slash(text, 1)?;
                let (email, rest) = parse_len_prefixed_slash(rest)?;
                let user_id = UserId::parse(rest).ok()?;
                Some(Self::Email {
                    has_no_email: flag == 1,
                    email: email.to_owned(),
                    user_id,
                })
            }
            MemberOrder::RoleAsc | MemberOrder::RoleDesc => {
                let (role_rank, rest) = parse_digit_slash(text, 1)?;
                let (flag, rest) = parse_digit_slash(rest, 1)?;
                let (label, rest) = parse_len_prefixed_slash(rest)?;
                let user_id = UserId::parse(rest).ok()?;
                Some(Self::Role {
                    role_rank,
                    has_no_name: flag == 1,
                    label: label.to_owned(),
                    user_id,
                })
            }
            MemberOrder::StateAsc | MemberOrder::StateDesc => {
                let (state_rank, rest) = parse_digit_slash(text, max_state_rank)?;
                let (flag, rest) = parse_digit_slash(rest, 1)?;
                let (label, rest) = parse_len_prefixed_slash(rest)?;
                let user_id = UserId::parse(rest).ok()?;
                Some(Self::State {
                    state_rank,
                    has_no_name: flag == 1,
                    label: label.to_owned(),
                    user_id,
                })
            }
        }
    }

    /// Returns whether this cursor's shape matches `order`.
    #[must_use]
    pub const fn matches_order(&self, order: MemberOrder) -> bool {
        matches!(
            (self, order),
            (Self::UserId(_), MemberOrder::UserId)
                | (
                    Self::Name { .. },
                    MemberOrder::NameAsc | MemberOrder::NameDesc
                )
                | (
                    Self::Email { .. },
                    MemberOrder::EmailAsc | MemberOrder::EmailDesc
                )
                | (
                    Self::Role { .. },
                    MemberOrder::RoleAsc | MemberOrder::RoleDesc
                )
                | (
                    Self::State { .. },
                    MemberOrder::StateAsc | MemberOrder::StateDesc
                )
        )
    }
}

/// Page, sort, and filter parameters for Organization Memberships.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrganizationMembershipQuery {
    /// Normalized emails active in this Organization's upstream directory.
    /// Display evidence only. Never used to grant access or link identities.
    pub active_directory_emails: HashSet<String>,
    /// Whether an identity-provider deployment sends invitations through an
    /// outbound directory hook (`can_resend_invitation`). When `false`,
    /// unjoined identity-provider Members classify as
    /// [`OrganizationMemberState::NotJoined`].
    pub can_resend_invitation: bool,
    /// Sort order for the page.
    pub order: MemberOrder,
    /// Continuation cursor matching [`Self::order`].
    pub after: Option<MemberCursor>,
    /// Maximum number of rows on the page.
    pub size: PageSize,
    /// Optional Organization role filter.
    pub role: Option<OrganizationRole>,
    /// Optional effective state filter.
    pub state: Option<OrganizationMemberState>,
    /// Optional trimmed, ASCII-lowercased substring filter on name or email.
    pub query: Option<String>,
}

impl OrganizationMembershipQuery {
    /// Whether the listed Member's email matches an active directory membership.
    #[must_use]
    pub fn active_in_directory(&self, profile: &UserProfile) -> bool {
        profile.email.as_deref().is_some_and(|email| {
            self.active_directory_emails
                .contains(&crate::profile::email_key(email))
        })
    }
}

/// Page, sort, and filter parameters for Workspace Memberships.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspaceMembershipQuery {
    /// Sort order for the page.
    pub order: MemberOrder,
    /// Continuation cursor matching [`Self::order`].
    pub after: Option<MemberCursor>,
    /// Maximum number of rows on the page.
    pub size: PageSize,
    /// Optional Workspace role filter.
    pub role: Option<WorkspaceRole>,
    /// Optional trimmed, ASCII-lowercased substring filter on name or email.
    pub query: Option<String>,
}

/// Page, sort, and filter parameters for Workspace Owners.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspaceOwnerQuery {
    /// Sort order for the page.
    pub order: MemberOrder,
    /// Continuation cursor matching [`Self::order`].
    pub after: Option<MemberCursor>,
    /// Maximum number of rows on the page.
    pub size: PageSize,
    /// Optional trimmed, ASCII-lowercased substring filter on name or email.
    pub query: Option<String>,
}

/// How the Organization Workspaces list orders its rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrganizationWorkspaceOrder {
    /// Legacy `workspace_id` byte order (ADR 0046 rolling-upgrade default).
    WorkspaceId,
    /// Display name A–Z, then Workspace id.
    NameAsc,
    /// Display name Z–A, then Workspace id.
    NameDesc,
    /// Active first, then Archived; ties break by [`Self::NameAsc`].
    StateAsc,
    /// Archived first, then Active; ties break by [`Self::NameAsc`].
    StateDesc,
}

/// State sort rank for Workspaces: Active (`0`) precedes Archived (`1`).
const fn workspace_state_rank(state: WorkspaceState) -> u8 {
    match state {
        WorkspaceState::Active => 0,
        WorkspaceState::Archived => 1,
    }
}

/// Plain-text continuation cursor for the Organization Workspaces list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrganizationWorkspaceCursor {
    /// Legacy `workspace_id` cursor.
    WorkspaceId(WorkspaceId),
    /// Cursor for [`OrganizationWorkspaceOrder::NameAsc`] and [`OrganizationWorkspaceOrder::NameDesc`].
    Name {
        /// ASCII-lowercased display name.
        name: String,
        /// Stable tiebreaker identity.
        workspace_id: WorkspaceId,
    },
    /// Cursor for [`OrganizationWorkspaceOrder::StateAsc`] and [`OrganizationWorkspaceOrder::StateDesc`].
    State {
        /// `0` for Active, `1` for Archived.
        state_rank: u8,
        /// ASCII-lowercased display name tiebreaker.
        name: String,
        /// Stable tiebreaker identity.
        workspace_id: WorkspaceId,
    },
}

impl OrganizationWorkspaceCursor {
    /// Builds the cursor for one Workspace row under `order`.
    #[must_use]
    pub fn for_row(
        order: OrganizationWorkspaceOrder,
        workspace_id: &WorkspaceId,
        display_name: &WorkspaceDisplayName,
        state: WorkspaceState,
    ) -> Self {
        let name = display_name.as_str().to_ascii_lowercase();
        match order {
            OrganizationWorkspaceOrder::WorkspaceId => Self::WorkspaceId(workspace_id.clone()),
            OrganizationWorkspaceOrder::NameAsc | OrganizationWorkspaceOrder::NameDesc => {
                Self::Name {
                    name,
                    workspace_id: workspace_id.clone(),
                }
            }
            OrganizationWorkspaceOrder::StateAsc | OrganizationWorkspaceOrder::StateDesc => {
                Self::State {
                    state_rank: workspace_state_rank(state),
                    name,
                    workspace_id: workspace_id.clone(),
                }
            }
        }
    }

    /// Serializes the cursor into its canonical plain-text wire form.
    #[must_use]
    pub fn to_cursor(&self) -> String {
        match self {
            Self::WorkspaceId(id) => id.to_string(),
            Self::Name { name, workspace_id } => {
                format!("{}/{}", encode_len_prefixed(name), workspace_id)
            }
            Self::State {
                state_rank,
                name,
                workspace_id,
            } => format!(
                "{}/{}/{}",
                state_rank,
                encode_len_prefixed(name),
                workspace_id
            ),
        }
    }

    /// Parses a plain-text cursor for `order`.
    #[must_use]
    pub fn from_cursor(order: OrganizationWorkspaceOrder, text: &str) -> Option<Self> {
        match order {
            OrganizationWorkspaceOrder::WorkspaceId => {
                WorkspaceId::parse(text).ok().map(Self::WorkspaceId)
            }
            OrganizationWorkspaceOrder::NameAsc | OrganizationWorkspaceOrder::NameDesc => {
                let (name, rest) = parse_len_prefixed_slash(text)?;
                let workspace_id = WorkspaceId::parse(rest).ok()?;
                Some(Self::Name {
                    name: name.to_owned(),
                    workspace_id,
                })
            }
            OrganizationWorkspaceOrder::StateAsc | OrganizationWorkspaceOrder::StateDesc => {
                let (state_rank, rest) = parse_digit_slash(text, 1)?;
                let (name, rest) = parse_len_prefixed_slash(rest)?;
                let workspace_id = WorkspaceId::parse(rest).ok()?;
                Some(Self::State {
                    state_rank,
                    name: name.to_owned(),
                    workspace_id,
                })
            }
        }
    }

    /// Returns whether this cursor's shape matches `order`.
    #[must_use]
    pub const fn matches_order(&self, order: OrganizationWorkspaceOrder) -> bool {
        matches!(
            (self, order),
            (
                Self::WorkspaceId(_),
                OrganizationWorkspaceOrder::WorkspaceId
            ) | (
                Self::Name { .. },
                OrganizationWorkspaceOrder::NameAsc | OrganizationWorkspaceOrder::NameDesc
            ) | (
                Self::State { .. },
                OrganizationWorkspaceOrder::StateAsc | OrganizationWorkspaceOrder::StateDesc
            )
        )
    }
}

/// Page, sort, and filter parameters for Organization Workspaces.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrganizationWorkspaceQuery {
    /// Sort order for the page.
    pub order: OrganizationWorkspaceOrder,
    /// Continuation cursor matching [`Self::order`].
    pub after: Option<OrganizationWorkspaceCursor>,
    /// Maximum number of rows on the page.
    pub size: PageSize,
    /// Optional Workspace lifecycle state filter.
    pub state: Option<WorkspaceState>,
    /// Optional trimmed, ASCII-lowercased substring filter on Workspace name or Owner name/email.
    pub query: Option<String>,
}

/// How the Workspace Agents list orders its rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AgentOrder {
    /// Legacy `agent_id` byte order (ADR 0046 rolling-upgrade default).
    AgentId,
    /// Display name A–Z, then Agent id.
    NameAsc,
    /// Display name Z–A, then Agent id.
    NameDesc,
    /// Blocked first, then Ready; ties break by [`Self::NameAsc`].
    StatusAsc,
    /// Ready first, then Blocked; ties break by [`Self::NameAsc`].
    StatusDesc,
    /// Creator name A–Z (named first, then unnamed by email); ties break by [`Self::NameAsc`].
    CreatorAsc,
    /// Creator name Z–A (named first, then unnamed by email); ties break by [`Self::NameAsc`].
    CreatorDesc,
}

/// Filter on an Agent's live readiness at the request's instant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AgentStatusFilter {
    /// Agent has no access blockers at `now`.
    Ready,
    /// Agent has at least one access blocker at `now`.
    Blocked,
}

/// Status sort rank for Agents: Blocked (`0`) precedes Ready (`1`), matching Wax tables.
const fn agent_status_rank(blocked: bool) -> u8 {
    if blocked { 0 } else { 1 }
}

/// Plain-text continuation cursor for the Workspace Agents list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AgentCursor {
    /// Legacy `agent_id` cursor.
    AgentId(PrincipalId),
    /// Cursor for [`AgentOrder::NameAsc`] and [`AgentOrder::NameDesc`].
    Name {
        /// ASCII-lowercased Agent display name.
        name: String,
        /// Stable tiebreaker identity.
        agent_id: PrincipalId,
    },
    /// Cursor for [`AgentOrder::StatusAsc`] and [`AgentOrder::StatusDesc`].
    Status {
        /// `0` for Blocked, `1` for Ready.
        status_rank: u8,
        /// ASCII-lowercased Agent display name tiebreaker.
        name: String,
        /// Stable tiebreaker identity.
        agent_id: PrincipalId,
    },
    /// Cursor for [`AgentOrder::CreatorAsc`] and [`AgentOrder::CreatorDesc`].
    Creator {
        /// Whether the creator has no display name.
        has_no_name: bool,
        /// Lowercased creator display name, or email when unnamed.
        creator_label: String,
        /// ASCII-lowercased Agent display name tiebreaker.
        name: String,
        /// Stable tiebreaker identity.
        agent_id: PrincipalId,
    },
}

impl AgentCursor {
    /// Builds the cursor for one Agent row under `order`.
    #[must_use]
    pub fn for_row(
        order: AgentOrder,
        agent_id: &PrincipalId,
        display_name: &AgentDisplayName,
        blocked: bool,
        creator_profile: &UserProfile,
    ) -> Self {
        let name = display_name.as_str().to_ascii_lowercase();
        match order {
            AgentOrder::AgentId => Self::AgentId(agent_id.clone()),
            AgentOrder::NameAsc | AgentOrder::NameDesc => Self::Name {
                name,
                agent_id: agent_id.clone(),
            },
            AgentOrder::StatusAsc | AgentOrder::StatusDesc => Self::Status {
                status_rank: agent_status_rank(blocked),
                name,
                agent_id: agent_id.clone(),
            },
            AgentOrder::CreatorAsc | AgentOrder::CreatorDesc => {
                let (has_no_name, creator_label) = member_name_key(creator_profile);
                Self::Creator {
                    has_no_name,
                    creator_label,
                    name,
                    agent_id: agent_id.clone(),
                }
            }
        }
    }

    /// Serializes the cursor into its canonical plain-text wire form.
    #[must_use]
    pub fn to_cursor(&self) -> String {
        match self {
            Self::AgentId(id) => id.as_str().to_owned(),
            Self::Name { name, agent_id } => {
                format!("{}/{}", encode_len_prefixed(name), agent_id)
            }
            Self::Status {
                status_rank,
                name,
                agent_id,
            } => format!("{}/{}/{}", status_rank, encode_len_prefixed(name), agent_id),
            Self::Creator {
                has_no_name,
                creator_label,
                name,
                agent_id,
            } => format!(
                "{}/{}/{}/{}",
                u8::from(*has_no_name),
                encode_len_prefixed(creator_label),
                encode_len_prefixed(name),
                agent_id
            ),
        }
    }

    /// Parses a plain-text cursor for `order`.
    #[must_use]
    pub fn from_cursor(order: AgentOrder, text: &str) -> Option<Self> {
        match order {
            AgentOrder::AgentId => PrincipalId::parse(text).ok().map(Self::AgentId),
            AgentOrder::NameAsc | AgentOrder::NameDesc => {
                let (name, rest) = parse_len_prefixed_slash(text)?;
                let agent_id = PrincipalId::parse(rest).ok()?;
                Some(Self::Name {
                    name: name.to_owned(),
                    agent_id,
                })
            }
            AgentOrder::StatusAsc | AgentOrder::StatusDesc => {
                let (status_rank, rest) = parse_digit_slash(text, 1)?;
                let (name, rest) = parse_len_prefixed_slash(rest)?;
                let agent_id = PrincipalId::parse(rest).ok()?;
                Some(Self::Status {
                    status_rank,
                    name: name.to_owned(),
                    agent_id,
                })
            }
            AgentOrder::CreatorAsc | AgentOrder::CreatorDesc => {
                let (flag, rest) = parse_digit_slash(text, 1)?;
                let (creator_label, rest) = parse_len_prefixed_slash(rest)?;
                let (name, rest) = parse_len_prefixed_slash(rest)?;
                let agent_id = PrincipalId::parse(rest).ok()?;
                Some(Self::Creator {
                    has_no_name: flag == 1,
                    creator_label: creator_label.to_owned(),
                    name: name.to_owned(),
                    agent_id,
                })
            }
        }
    }

    /// Returns whether this cursor's shape matches `order`.
    #[must_use]
    pub const fn matches_order(&self, order: AgentOrder) -> bool {
        matches!(
            (self, order),
            (Self::AgentId(_), AgentOrder::AgentId)
                | (
                    Self::Name { .. },
                    AgentOrder::NameAsc | AgentOrder::NameDesc
                )
                | (
                    Self::Status { .. },
                    AgentOrder::StatusAsc | AgentOrder::StatusDesc
                )
                | (
                    Self::Creator { .. },
                    AgentOrder::CreatorAsc | AgentOrder::CreatorDesc
                )
        )
    }
}

/// Page, sort, and filter parameters for Workspace Agents.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentQuery {
    /// Sort order for the page.
    pub order: AgentOrder,
    /// Continuation cursor matching [`Self::order`].
    pub after: Option<AgentCursor>,
    /// Maximum number of rows on the page.
    pub size: PageSize,
    /// Optional readiness filter evaluated at the request's instant.
    pub status: Option<AgentStatusFilter>,
    /// Optional trimmed, ASCII-lowercased substring filter on Agent display name.
    pub query: Option<String>,
}

fn encode_len_prefixed(text: &str) -> String {
    format!("{}:{text}", text.len())
}

fn parse_digit_slash(input: &str, max: u8) -> Option<(u8, &str)> {
    let (digit, rest) = input.split_once('/')?;
    if digit.len() != 1 {
        return None;
    }
    let byte = digit.as_bytes().first().copied()?;
    if !byte.is_ascii_digit() {
        return None;
    }
    let value = byte - b'0';
    if value > max {
        return None;
    }
    Some((value, rest))
}

fn parse_len_prefixed_slash(input: &str) -> Option<(&str, &str)> {
    let (len_str, after_colon) = input.split_once(':')?;
    if len_str.is_empty() || (len_str.len() > 1 && len_str.starts_with('0')) {
        return None;
    }
    if !len_str.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let len: usize = len_str.parse().ok()?;
    let (text, after_text) = after_colon.split_at_checked(len)?;
    if text.chars().any(char::is_control) {
        return None;
    }
    let rest = after_text.strip_prefix('/')?;
    Some((text, rest))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_list_query_trims_folds_ascii_and_rejects_invalid_text() {
        assert_eq!(parse_list_query("").unwrap(), None);
        assert_eq!(parse_list_query("   \t\n ").unwrap(), None);
        assert_eq!(
            parse_list_query("  Saúl_100%  ").unwrap().as_deref(),
            Some("saúl_100%")
        );
        assert!(matches!(
            parse_list_query("has\0nul"),
            Err(Error::InvalidInput(_))
        ));
        let max_len = "a".repeat(MAX_LIST_QUERY_BYTES);
        assert_eq!(parse_list_query(&max_len).unwrap(), Some(max_len));
        let too_long = "a".repeat(MAX_LIST_QUERY_BYTES + 1);
        assert!(matches!(
            parse_list_query(&too_long),
            Err(Error::InvalidInput(_))
        ));
    }

    #[test]
    fn member_cursors_round_trip_including_special_characters() {
        let user_id = UserId::parse("550e8400-e29b-41d4-a716-446655440000").unwrap();
        let profile = UserProfile {
            user_id: user_id.clone(),
            name: Some("Saúl / Ops: Team".to_string()),
            given_name: None,
            family_name: None,
            email: Some("Saul@WithCoral.com".to_string()),
            local: false,
        };
        for order in [
            MemberOrder::UserId,
            MemberOrder::NameAsc,
            MemberOrder::NameDesc,
            MemberOrder::EmailAsc,
            MemberOrder::EmailDesc,
            MemberOrder::RoleAsc,
            MemberOrder::RoleDesc,
            MemberOrder::StateAsc,
            MemberOrder::StateDesc,
        ] {
            let org_cursor = MemberCursor::for_organization_member(
                order,
                &profile,
                OrganizationRole::Member,
                OrganizationMemberState::NotJoined,
            );
            let encoded = org_cursor.to_cursor();
            let decoded = MemberCursor::from_organization_cursor(order, &encoded).unwrap();
            assert_eq!(decoded, org_cursor, "{order:?}: {encoded}");
            assert_eq!(decoded.to_cursor(), encoded);

            let ws_cursor =
                MemberCursor::for_workspace_member(order, &profile, WorkspaceRole::Member, false);
            let ws_encoded = ws_cursor.to_cursor();
            let ws_decoded = MemberCursor::from_workspace_cursor(order, &ws_encoded).unwrap();
            assert_eq!(ws_decoded, ws_cursor, "{order:?}: {ws_encoded}");
        }
        // Workspace cursor parser rejects organization-only state ranks (NotJoined = 2, Disabled = 3).
        let org_only = MemberCursor::for_organization_member(
            MemberOrder::StateAsc,
            &profile,
            OrganizationRole::Owner,
            OrganizationMemberState::NotJoined,
        )
        .to_cursor();
        assert!(MemberCursor::from_workspace_cursor(MemberOrder::StateAsc, &org_only).is_none());
        // Leading zero length rejected.
        assert!(
            MemberCursor::from_organization_cursor(
                MemberOrder::NameAsc,
                "0/04:test/550e8400-e29b-41d4-a716-446655440000"
            )
            .is_none()
        );
        // Control characters rejected.
        assert!(
            MemberCursor::from_organization_cursor(
                MemberOrder::NameAsc,
                "0/3:a\0b/550e8400-e29b-41d4-a716-446655440000"
            )
            .is_none()
        );
    }

    #[test]
    fn workspace_and_agent_cursors_round_trip() {
        let ws = WorkspaceId::parse("550e8400-e29b-41d4-a716-446655440000").unwrap();
        let ws_name = WorkspaceDisplayName::parse("Prod / US:1").unwrap();
        for order in [
            OrganizationWorkspaceOrder::WorkspaceId,
            OrganizationWorkspaceOrder::NameAsc,
            OrganizationWorkspaceOrder::NameDesc,
            OrganizationWorkspaceOrder::StateAsc,
            OrganizationWorkspaceOrder::StateDesc,
        ] {
            let cursor = OrganizationWorkspaceCursor::for_row(
                order,
                &ws,
                &ws_name,
                WorkspaceState::Archived,
            );
            let encoded = cursor.to_cursor();
            let decoded = OrganizationWorkspaceCursor::from_cursor(order, &encoded).unwrap();
            assert_eq!(decoded, cursor);
        }

        let agent = PrincipalId::parse("agent:550e8400-e29b-41d4-a716-446655440001").unwrap();
        let agent_name = AgentDisplayName::parse("CI / Runner:2").unwrap();
        let creator = UserProfile {
            user_id: UserId::parse("550e8400-e29b-41d4-a716-446655440002").unwrap(),
            name: None,
            given_name: None,
            family_name: None,
            email: Some("brad@withcoral.com".to_string()),
            local: false,
        };
        for order in [
            AgentOrder::AgentId,
            AgentOrder::NameAsc,
            AgentOrder::NameDesc,
            AgentOrder::StatusAsc,
            AgentOrder::StatusDesc,
            AgentOrder::CreatorAsc,
            AgentOrder::CreatorDesc,
        ] {
            let cursor = AgentCursor::for_row(order, &agent, &agent_name, true, &creator);
            let encoded = cursor.to_cursor();
            let decoded = AgentCursor::from_cursor(order, &encoded).unwrap();
            assert_eq!(decoded, cursor);
        }

        // Long valid display names (>4096 bytes) must still round-trip through cursors.
        let long_ws = WorkspaceDisplayName::parse(&"w".repeat(5000)).unwrap();
        let ws_cursor = OrganizationWorkspaceCursor::for_row(
            OrganizationWorkspaceOrder::NameAsc,
            &ws,
            &long_ws,
            WorkspaceState::Active,
        );
        assert_eq!(
            OrganizationWorkspaceCursor::from_cursor(
                OrganizationWorkspaceOrder::NameAsc,
                &ws_cursor.to_cursor(),
            ),
            Some(ws_cursor)
        );
        let long_agent = AgentDisplayName::parse(&"a".repeat(5000)).unwrap();
        let agent_cursor =
            AgentCursor::for_row(AgentOrder::NameAsc, &agent, &long_agent, true, &creator);
        assert_eq!(
            AgentCursor::from_cursor(AgentOrder::NameAsc, &agent_cursor.to_cursor()),
            Some(agent_cursor)
        );
    }

    // Catches: plain identity-provider deployments (without a directory hook)
    // classifying unjoined Members as Invited instead of NotJoined, or breaking
    // Built-in Sign-in / directory-backed Invitation classification.
    #[test]
    fn organization_member_state_distinguishes_plain_idp_from_sent_invitations() {
        for (mode, can_resend, expected_unjoined) in [
            (InviteMode::None, false, OrganizationMemberState::NotJoined),
            (InviteMode::None, true, OrganizationMemberState::NotJoined),
            (
                InviteMode::CredentialLink,
                false,
                OrganizationMemberState::Invited,
            ),
            (
                InviteMode::IdentityProvider,
                false,
                OrganizationMemberState::NotJoined,
            ),
            (
                InviteMode::IdentityProvider,
                true,
                OrganizationMemberState::Invited,
            ),
        ] {
            let unjoined = OrganizationMemberState::unjoined(mode, can_resend);
            assert_eq!(unjoined, expected_unjoined, "{mode:?} {can_resend}");
            assert_eq!(
                OrganizationMemberState::classify(true, false, unjoined),
                OrganizationMemberState::Disabled
            );
            assert_eq!(
                OrganizationMemberState::classify(true, true, unjoined),
                OrganizationMemberState::Disabled
            );
            assert_eq!(
                OrganizationMemberState::classify(false, true, unjoined),
                OrganizationMemberState::Enabled
            );
            assert_eq!(
                OrganizationMemberState::classify(false, false, unjoined),
                expected_unjoined
            );
        }
    }
}
