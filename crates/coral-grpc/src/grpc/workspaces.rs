use super::status::{self, invalid, safe_status, safe_status_with};
use super::{GrpcServices, PrivateAudience, ResourcePath, management as wire};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use coral_db::{PageKey, PageRequest, PageSize, UnixNanos};
use coral_workspace::{
    AuthenticatedUser, ChangeContext, IfMatch, RequestId, ResourceMetadata, TraceId,
    WorkspaceDisplayName, WorkspaceEvidence, WorkspaceId,
};
use tonic::{Request, Response, Status};

/// The User a management request authenticated as, with the request's time:
/// the instant its authentication read the server's clock.
///
/// That one reading dates everything the handler decides before it waits on
/// outside work: [`change`] dates the change by it, and a handler that needs
/// the time again takes [`Self::now`]. It stands for its User wherever a
/// domain call borrows one.
#[derive(Clone)]
pub(super) struct ManagementUser {
    user: AuthenticatedUser,
    now: UnixNanos,
}

impl ManagementUser {
    /// The request's time.
    pub(super) const fn now(&self) -> UnixNanos {
        self.now
    }

    /// The User alone, for a domain call that takes one by value.
    pub(super) fn into_user(self) -> AuthenticatedUser {
        self.user
    }
}

impl std::ops::Deref for ManagementUser {
    type Target = AuthenticatedUser;

    fn deref(&self) -> &AuthenticatedUser {
        &self.user
    }
}

impl GrpcServices {
    pub(super) async fn management_user<T>(
        &self,
        request: &Request<T>,
    ) -> Result<ManagementUser, Status> {
        let (principal, now) = self
            .principal_at(request, None, PrivateAudience::Reef)
            .await?;
        let user = principal
            .authenticated_user()
            .cloned()
            .ok_or_else(status::unauthenticated)?;
        Ok(ManagementUser { user, now })
    }
    async fn workspace_view(
        &self,
        user: &AuthenticatedUser,
        id: &WorkspaceId,
    ) -> Result<wire::Workspace, Status> {
        let (evidence, meta) = self
            .workspaces
            .inspect_workspace(user, id)
            .await
            .map_err(error)?;
        let own = self
            .workspaces
            .inspect_user_profile(user, id, user.user_id())
            .await
            .map_err(error)?;
        Ok(self.workspace_projection(user, &evidence, meta, profile(own)))
    }

    /// Projects one Workspace as `user` sees it, with `own`, that User's profile.
    fn workspace_projection(
        &self,
        user: &AuthenticatedUser,
        evidence: &WorkspaceEvidence,
        meta: ResourceMetadata,
        own: wire::UserProfile,
    ) -> wire::Workspace {
        let id = evidence.workspace().id();
        let mut view = workspace(evidence, meta);
        view.current_user = format!("users/{}", user.user_id());
        view.current_user_profile = Some(own);
        view.mcp_endpoint = self
            .context
            .mcp_origin
            .get()
            .map_or_else(String::new, |origin| {
                format!("{origin}/workspaces/{id}/mcp")
            });
        // Only a deployment with sign-in can ask which Workspace `/mcp` serves.
        if self.context.authentication.signs_in()
            && let Some(origin) = self.context.mcp_origin.get()
        {
            view.organization_mcp_endpoint = format!("{origin}/mcp");
        }
        view.invite_mode = invite_mode(self.context.invite_mode).into();
        view.can_resend_invitation = Some(self.organization_people.can_resend_invitation());
        view
    }
}

/// The context of the change `user`'s request makes, dated by the request's time.
pub(super) fn change(user: ManagementUser) -> ChangeContext {
    ChangeContext::new(user.user, user.now, TraceId::current_or_new())
}
pub(super) fn workspace_id(name: &str) -> Result<WorkspaceId, Status> {
    ResourcePath::new(name).workspace()
}
/// An instant as the wire carries it. This is the adapter's one conversion
/// from an instant to a protobuf `Timestamp`.
pub(super) fn timestamp(instant: UnixNanos) -> prost_types::Timestamp {
    let nanos = instant.get();
    prost_types::Timestamp {
        seconds: nanos.div_euclid(1_000_000_000),
        nanos: i32::try_from(nanos.rem_euclid(1_000_000_000))
            .expect("nanosecond remainder fits i32"),
    }
}
fn workspace(evidence: &WorkspaceEvidence, meta: ResourceMetadata) -> wire::Workspace {
    let w = evidence.workspace();
    wire::Workspace {
        name: format!("workspaces/{}", w.id()),
        display_name: w.display_name().as_str().into(),
        state: state(w.state()).into(),
        current_user: String::new(),
        current_user_profile: None,
        mcp_endpoint: String::new(),
        organization_mcp_endpoint: String::new(),
        invite_mode: wire::InviteMode::Unspecified.into(),
        can_resend_invitation: None,
        etag: meta.version.to_string(),
        create_time: meta.created_at.map(timestamp),
        update_time: meta.updated_at.map(timestamp),
        effective_role: role(evidence.effective_role()).into(),
    }
}
pub(super) fn profile(profile: coral_workspace::UserProfile) -> wire::UserProfile {
    wire::UserProfile {
        user: format!("users/{}", profile.user_id),
        display_name: profile.name.unwrap_or_default(),
        email: profile.email.unwrap_or_default(),
        local: profile.local,
    }
}

pub(super) const fn invite_mode(mode: coral_workspace::InviteMode) -> wire::InviteMode {
    match mode {
        coral_workspace::InviteMode::None => wire::InviteMode::None,
        coral_workspace::InviteMode::CredentialLink => wire::InviteMode::CredentialLink,
        coral_workspace::InviteMode::IdentityProvider => wire::InviteMode::IdentityProvider,
    }
}

pub(super) fn role(role: coral_workspace::WorkspaceRole) -> wire::WorkspaceRole {
    match role {
        coral_workspace::WorkspaceRole::Owner => wire::WorkspaceRole::Owner,
        coral_workspace::WorkspaceRole::Member => wire::WorkspaceRole::Member,
    }
}
pub(super) fn state(state: coral_workspace::WorkspaceState) -> wire::WorkspaceState {
    match state {
        coral_workspace::WorkspaceState::Active => wire::WorkspaceState::Active,
        coral_workspace::WorkspaceState::Archived => wire::WorkspaceState::Archived,
    }
}
pub(super) fn owner(owner: coral_workspace::WorkspaceOwner) -> wire::WorkspaceOwner {
    wire::WorkspaceOwner {
        user: format!("users/{}", owner.profile.user_id),
        profile: Some(profile(owner.profile)),
        enabled: owner.enabled,
    }
}
pub(super) fn mask(
    mask: Option<prost_types::FieldMask>,
    allowed: &[&str],
) -> Result<Vec<String>, Status> {
    let paths = mask.ok_or_else(invalid)?.paths;
    if paths.is_empty() || paths.iter().any(|p| !allowed.contains(&p.as_str())) {
        return Err(invalid());
    }
    Ok(paths)
}

pub(super) fn error(error: coral_workspace::Error) -> Status {
    use coral_workspace::Error as E;
    let (code, reason) = match error {
        E::InvalidInput(_) => (tonic::Code::InvalidArgument, "INVALID_ARGUMENT"),
        E::WorkspaceNotFound
        | E::MembershipNotFound
        | E::AgentNotFound
        | E::OrganizationMembershipNotFound => (tonic::Code::NotFound, "NOT_FOUND"),
        E::PermissionDenied(_) => (tonic::Code::PermissionDenied, "PERMISSION_DENIED"),
        E::EtagMismatch | E::OrganizationAuthorityConflict => {
            (tonic::Code::Aborted, "ETAG_MISMATCH")
        }
        E::AmbiguousEmail => (tonic::Code::FailedPrecondition, "AMBIGUOUS_EMAIL"),
        E::EmailHeld(holder) => {
            return safe_status_with(
                tonic::Code::AlreadyExists,
                "EMAIL_HELD",
                [(
                    "membership",
                    super::organization_memberships::member_name(&holder),
                )],
            );
        }
        E::EmailAdmissionOff | E::EmailChangesOff | E::ProfileNameChangesOff => {
            (tonic::Code::FailedPrecondition, "NOT_ALLOWED_BY_SIGN_IN")
        }
        E::ProfileManagedByDirectory => (
            tonic::Code::FailedPrecondition,
            "PROFILE_MANAGED_BY_DIRECTORY",
        ),
        E::DirectoryManagedUserActive => (
            tonic::Code::FailedPrecondition,
            "DIRECTORY_MANAGED_USER_ACTIVE",
        ),
        E::RequestAlreadyApplied => (tonic::Code::FailedPrecondition, "REQUEST_ALREADY_APPLIED"),
        E::MembershipAlreadyExists => (tonic::Code::AlreadyExists, "MEMBERSHIP_ALREADY_EXISTS"),
        E::WorkspaceArchived => (tonic::Code::FailedPrecondition, "WORKSPACE_ARCHIVED"),
        E::LastWorkspaceOwner => (tonic::Code::FailedPrecondition, "LAST_WORKSPACE_OWNER"),
        E::LastOrganizationOwner => (tonic::Code::FailedPrecondition, "LAST_ORGANIZATION_OWNER"),
        E::OrganizationOwnerAlreadyExists => (
            tonic::Code::AlreadyExists,
            "ORGANIZATION_OWNER_ALREADY_EXISTS",
        ),
        E::MemberTargetNotEnabled => (tonic::Code::FailedPrecondition, "MEMBER_TARGET_NOT_ENABLED"),
        // A defect in Coral, which no retry of the request corrects.
        E::AccessRemovalMismatch => (tonic::Code::Internal, "INTERNAL"),
        E::OwnerTransferRequired => (tonic::Code::FailedPrecondition, "OWNER_TRANSFER_REQUIRED"),
        E::OwnerTargetNotEnabled => (tonic::Code::FailedPrecondition, "OWNER_TARGET_NOT_ENABLED"),
        E::WorkspaceAlreadyActive
        | E::WorkspaceAlreadyArchived
        | E::AgentDisabled
        | E::AgentRegistrationExpired => {
            (tonic::Code::FailedPrecondition, "INVALID_LIFECYCLE_STATE")
        }
        E::InvalidAgentCredential => (tonic::Code::Unauthenticated, "UNAUTHENTICATED"),
        // Retrying can succeed. Name every variant so a new one needs a wire decision.
        E::CredentialGeneration | E::CorruptData(_) | E::Database(_) | E::EventFields(_) => {
            (tonic::Code::Unavailable, "UNAVAILABLE")
        }
    };
    safe_status(code, reason)
}

pub(super) fn auth_error(error: coral_auth::Error) -> Status {
    match error {
        coral_auth::Error::Organization(error) => self::error(error),
        coral_auth::Error::CorruptData(_) | coral_auth::Error::Database(_) => status::unavailable(),
    }
}

/// The status of one coral-administration failure. An error that wraps
/// another module's reports what that error reports alone.
pub(super) fn administration_error(error: coral_administration::Error) -> Status {
    use coral_administration::Error as E;
    match error {
        E::Workspace(error) => self::error(error),
        E::Provider(error) => super::providers::error(error),
        E::Tools(error) => super::authored_tools::error(error),
        E::Policy(error) => super::policies::error(error),
        E::Auth(error) => self::auth_error(error),
        E::UndefinedSecretStore => {
            safe_status(tonic::Code::FailedPrecondition, "SECRET_STORE_NOT_DEFINED")
        }
        E::Database(_) => status::unavailable(),
    }
}
/// The size of the page a list request asks for: zero selects the default of
/// 30, and a negative size, a size over `limit`, or a continuation too long to
/// be one, is refused.
fn page_size(limit: u32, size: i32, continuation: &str) -> Result<u32, Status> {
    let size = u32::try_from(size).map_err(|_error| invalid())?;
    if size > limit || continuation.len() > 4096 {
        return Err(invalid());
    }
    Ok(if size == 0 { 30 } else { size })
}

/// The size of the page a list request asks for, bounded by [`coral_workspace::MAX_LIST_PAGE_SIZE`].
fn list_page_size(size: i32, continuation: &str) -> Result<PageSize, Status> {
    PageSize::new(page_size(
        coral_workspace::MAX_LIST_PAGE_SIZE,
        size,
        continuation,
    )?)
    .ok_or_else(invalid)
}

/// The page a request asks for, of a list that its owner pages by the key `K`
/// (ADR 0037): at most `size` items after the key that `after` spells, or
/// from the start when it is empty. The cursor binds nothing, so the owner
/// scopes and authorizes every page from the request alone.
pub(super) fn page_request<K: PageKey>(size: i32, after: &str) -> Result<PageRequest<K>, Status> {
    let size = PageSize::new(page_size(coral_workspace::MAX_LIST_PAGE_SIZE, size, after)?)
        .ok_or_else(invalid)?;
    let after = if after.is_empty() {
        None
    } else {
        Some(K::from_cursor(after).ok_or_else(invalid)?)
    };
    Ok(PageRequest { after, size })
}

/// The cursor of the page after one whose owner returned `next_after`: the
/// key as text, or empty on the last page.
pub(super) fn next_after<K: PageKey>(next_after: Option<&K>) -> String {
    next_after.map_or_default(PageKey::to_cursor)
}

/// The rolling-upgrade continuation contract for a list moving from a scoped
/// `page_token` to a plain [`PageKey`] cursor (ADR 0037, ADR 0046).
#[derive(Clone, Copy)]
pub(super) struct RollingPageToken<'a> {
    scope: &'a str,
    legacy_prefix: &'a str,
    limit: u32,
}

impl<'a> RollingPageToken<'a> {
    pub(super) fn new(scope: &'a str, legacy_prefix: &'a str) -> Self {
        debug_assert!(
            is_legacy_token_scope(scope),
            "unexpected rolling page token scope: {scope}"
        );
        Self {
            scope,
            legacy_prefix,
            limit: coral_workspace::MAX_LIST_PAGE_SIZE,
        }
    }

    pub(super) const fn with_limit(self, limit: u32) -> Self {
        Self { limit, ..self }
    }

    /// Decodes a [`PageRequest`], accepting both a previous-release scoped
    /// `(scope, "{legacy_prefix}{key}")` token and a plain `key` cursor.
    pub(super) fn page_request<K: PageKey>(
        self,
        size: i32,
        token: &str,
    ) -> Result<PageRequest<K>, Status> {
        let size = PageSize::new(page_size(self.limit, size, token)?).ok_or_else(invalid)?;
        let after = if token.is_empty() {
            None
        } else if let Some((bound, wire_after)) = decode_scoped_token(token) {
            if bound != self.scope || wire_after.is_empty() {
                return Err(invalid());
            }
            let raw = wire_after
                .strip_prefix(self.legacy_prefix)
                .ok_or_else(invalid)?;
            Some(K::from_cursor(raw).ok_or_else(invalid)?)
        } else {
            Some(K::from_cursor(token).ok_or_else(invalid)?)
        };
        Ok(PageRequest { after, size })
    }

    /// Encodes `next_after` as a scoped `page_token` so a previous-release peer
    /// in a rolling upgrade can serve the next page (ADR 0046).
    pub(super) fn next_page_token<K: PageKey>(
        self,
        next_after: Option<&K>,
    ) -> Result<String, Status> {
        match next_after {
            Some(key) => page_token(
                self.scope,
                &format!("{}{}", self.legacy_prefix, key.to_cursor()),
            ),
            None => Ok(String::new()),
        }
    }

    /// Decodes either a legacy scoped/plain ID cursor (`is_legacy == true`) or
    /// a sorted composite cursor via `parse_sorted`.
    pub(super) fn sorted_page_request<Legacy: PageKey, Cursor>(
        self,
        is_legacy: bool,
        size: i32,
        token: &str,
        wrap_legacy: impl FnOnce(Legacy) -> Cursor,
        parse_sorted: impl FnOnce(&str) -> Option<Cursor>,
    ) -> Result<(PageSize, Option<Cursor>), Status> {
        if is_legacy {
            let asked = self.page_request::<Legacy>(size, token)?;
            Ok((asked.size, asked.after.map(wrap_legacy)))
        } else {
            let size = list_page_size(size, token)?;
            let after = if token.is_empty() {
                None
            } else {
                Some(parse_sorted(token).ok_or_else(invalid)?)
            };
            Ok((size, after))
        }
    }

    /// Encodes `next_after` as either a legacy scoped token (`is_legacy == true`)
    /// or a plain-text composite cursor via `to_cursor`.
    pub(super) fn sorted_next_page_token<Legacy: PageKey, Cursor>(
        self,
        is_legacy: bool,
        next_after: Option<&Cursor>,
        extract_legacy: impl FnOnce(&Cursor) -> Option<&Legacy>,
        to_cursor: impl FnOnce(&Cursor) -> String,
    ) -> Result<String, Status> {
        match next_after {
            Some(cursor) if is_legacy => self.next_page_token(extract_legacy(cursor)),
            Some(cursor) => Ok(to_cursor(cursor)),
            None => Ok(String::new()),
        }
    }
}

fn decode_scoped_token(token: &str) -> Option<(String, String)> {
    let bytes = URL_SAFE_NO_PAD.decode(token).ok()?;
    let (bound, wire_after): (String, String) = serde_json::from_slice(&bytes).ok()?;
    let canonical = serde_json::to_vec(&(&bound, &wire_after)).ok()?;
    if URL_SAFE_NO_PAD.encode(canonical) != token || !is_legacy_token_scope(&bound) {
        return None;
    }
    Some((bound, wire_after))
}

/// Whether `scope` has one of the collection-bound shapes that [`page_token`]
/// mints, so [`RollingPageToken`] distinguishes a previous-release scoped token
/// (including a cross-user or cross-collection one, which must fail closed)
/// from a plain [`PageKey`] whose text happens to decode as a base64 JSON pair.
fn is_legacy_token_scope(scope: &str) -> bool {
    let valid_user = |user: &str| coral_workspace::UserId::parse(user).is_ok();
    if let Some(user) = scope
        .strip_suffix(":workspaces")
        .or_else(|| scope.strip_suffix(":organizationMemberships"))
        .or_else(|| scope.strip_suffix(":organizationWorkspaces"))
    {
        return valid_user(user);
    }
    if let Some(prefix) = scope
        .strip_suffix(":agents")
        .or_else(|| scope.strip_suffix(":memberships"))
        .or_else(|| scope.strip_suffix(":owners"))
    {
        return prefix
            .rsplit_once(':')
            .is_some_and(|(user, ws)| valid_user(user) && WorkspaceId::parse(ws).is_ok());
    }
    if let Some(prefix) = scope.strip_suffix(":providers") {
        return prefix
            .rsplit_once(":workspaces/")
            .is_some_and(|(user, ws)| valid_user(user) && WorkspaceId::parse(ws).is_ok());
    }
    if let Some(prefix) = scope
        .strip_suffix(":tools")
        .or_else(|| scope.strip_suffix(":tool-access"))
    {
        return prefix
            .rsplit_once("/providers/")
            .is_some_and(|(rest, provider)| {
                coral_provider::ProviderId::parse(provider).is_ok()
                    && rest.rsplit_once(":workspaces/").is_some_and(|(user, ws)| {
                        valid_user(user) && WorkspaceId::parse(ws).is_ok()
                    })
            });
    }
    false
}

/// Tokens are opaque continuation positions, never authority. Every page reloads
/// current visibility; binding to User, parent and collection prevents reuse elsewhere.
/// Decodes a non-authorizing continuation before a bounded repository read.
fn page_start(size: i32, token: &str, scope: &str) -> Result<(u32, String), Status> {
    debug_assert!(
        is_legacy_token_scope(scope),
        "unexpected page token scope: {scope}"
    );
    let size = page_size(coral_workspace::MAX_LIST_PAGE_SIZE, size, token)?;
    let after = if token.is_empty() {
        String::new()
    } else {
        let bytes = URL_SAFE_NO_PAD.decode(token).map_err(|_error| invalid())?;
        let (bound, after): (String, String) =
            serde_json::from_slice(&bytes).map_err(|_error| invalid())?;
        if bound != scope {
            return Err(invalid());
        }
        after
    };
    Ok((size, after))
}

pub(super) fn page<T>(
    values: Vec<T>,
    size: i32,
    token: &str,
    scope: &str,
    key: impl Fn(&T) -> String,
) -> Result<(Vec<T>, String), Status> {
    let (size, after) = page_start(size, token, scope)?;
    page_of(values, size, &after, scope, key)
}

/// Cuts `values` to the page after `after`, whose size [`page_start`] decoded.
fn page_of<T>(
    mut values: Vec<T>,
    size: u32,
    after: &str,
    scope: &str,
    key: impl Fn(&T) -> String,
) -> Result<(Vec<T>, String), Status> {
    let size = usize::try_from(size).map_err(|_error| invalid())?;
    values.sort_by_key(&key);
    values.retain(|v| key(v).as_str() > after);
    let more = values.len() > size;
    values.truncate(size);
    let next = match values.last().filter(|_| more) {
        Some(last) => page_token(scope, &key(last))?,
        None => String::new(),
    };
    Ok((values, next))
}

/// Encodes the continuation after `after`, bound to `scope`, for [`page_start`].
fn page_token(scope: &str, after: &str) -> Result<String, Status> {
    Ok(URL_SAFE_NO_PAD
        .encode(serde_json::to_vec(&(scope, after)).map_err(|_error| status::internal())?))
}

#[tonic::async_trait]
impl wire::workspace_service_server::WorkspaceService for GrpcServices {
    async fn create_workspace(
        &self,
        request: Request<wire::CreateWorkspaceRequest>,
    ) -> Result<Response<wire::Workspace>, Status> {
        let user = self.management_user(&request).await?;
        let input = request.into_inner();
        let created = self
            .workspace_workflow
            .create_workspace(
                &change(user.clone()),
                &RequestId::parse(&input.request_id).map_err(error)?,
                WorkspaceDisplayName::parse(&input.display_name).map_err(error)?,
            )
            .await
            .map_err(administration_error)?;
        Ok(Response::new(
            self.workspace_view(&user, created.id()).await?,
        ))
    }
    async fn list_workspaces(
        &self,
        request: Request<wire::ListWorkspacesRequest>,
    ) -> Result<Response<wire::ListWorkspacesResponse>, Status> {
        let user = self.management_user(&request).await?;
        let input = request.into_inner();
        let listed = self
            .workspaces
            .inspect_workspaces(&user)
            .await
            .map_err(error)?;
        let own = profile(listed.profile);
        let (values, next_page_token) = page(
            listed.workspaces,
            input.page_size,
            &input.page_token,
            &format!("{}:workspaces", user.user_id()),
            |(evidence, _)| evidence.workspace().listing_key(),
        )?;
        let workspaces = values
            .into_iter()
            .map(|(evidence, meta)| self.workspace_projection(&user, &evidence, meta, own.clone()))
            .collect();
        Ok(Response::new(wire::ListWorkspacesResponse {
            workspaces,
            next_page_token,
        }))
    }
    async fn get_workspace(
        &self,
        request: Request<wire::GetWorkspaceRequest>,
    ) -> Result<Response<wire::Workspace>, Status> {
        let user = self.management_user(&request).await?;
        Ok(Response::new(
            self.workspace_view(&user, &workspace_id(&request.get_ref().name)?)
                .await?,
        ))
    }
    async fn update_workspace(
        &self,
        request: Request<wire::UpdateWorkspaceRequest>,
    ) -> Result<Response<wire::Workspace>, Status> {
        let user = self.management_user(&request).await?;
        let input = request.into_inner();
        mask(input.update_mask, &["display_name"])?;
        let w = input.workspace.ok_or_else(invalid)?;
        let id = workspace_id(&w.name)?;
        self.workspaces
            .update_display_name(
                &change(user.clone()),
                &id,
                &IfMatch::parse(&w.etag).map_err(error)?,
                WorkspaceDisplayName::parse(&w.display_name).map_err(error)?,
            )
            .await
            .map_err(error)?;
        Ok(Response::new(self.workspace_view(&user, &id).await?))
    }
    async fn archive_workspace(
        &self,
        request: Request<wire::ArchiveWorkspaceRequest>,
    ) -> Result<Response<wire::Workspace>, Status> {
        let user = self.management_user(&request).await?;
        let input = request.into_inner();
        let id = workspace_id(&input.name)?;
        self.workspaces
            .archive(
                &change(user.clone()),
                &id,
                &IfMatch::parse(&input.etag).map_err(error)?,
            )
            .await
            .map_err(error)?;
        Ok(Response::new(self.workspace_view(&user, &id).await?))
    }
    async fn restore_workspace(
        &self,
        request: Request<wire::RestoreWorkspaceRequest>,
    ) -> Result<Response<wire::Workspace>, Status> {
        let user = self.management_user(&request).await?;
        let input = request.into_inner();
        let id = workspace_id(&input.name)?;
        self.workspaces
            .restore(
                &change(user.clone()),
                &id,
                &IfMatch::parse(&input.etag).map_err(error)?,
            )
            .await
            .map_err(error)?;
        Ok(Response::new(self.workspace_view(&user, &id).await?))
    }
}

#[cfg(test)]
mod tests {
    use base64::Engine as _;
    use coral_db::PageKey;
    use coral_tools::{PrivateToolPath, SharedToolLifecycleEventKey};
    use coral_workspace::Error as E;
    use tonic::Code;

    // Catches: a page size out of bounds or text that is no key of the list
    // being served, a default other than 30, or a cursor that is not the
    // key's own text.
    #[test]
    fn a_page_request_reads_its_size_and_the_key_its_cursor_spells() {
        let path = |size, after: &str| {
            super::page_request::<PrivateToolPath>(size, after)
                .map(|page| (page.size.get(), page.after.as_ref().map(PageKey::to_cursor)))
                .map_err(|status| (status.code(), status.message().to_owned()))
        };
        let invalid = || Err((Code::InvalidArgument, "INVALID_ARGUMENT".to_owned()));
        for (size, after, expected) in [
            (0, "", Ok((30, None))),
            (1, "", Ok((1, None))),
            (100, "", Ok((100, None))),
            (
                2,
                "reports.total",
                Ok((2, Some("reports.total".to_owned()))),
            ),
            (-1, "", invalid()),
            (101, "", invalid()),
            (2, "not a path", invalid()),
            (2, "30/00000000-0000-4000-8000-000000000000", invalid()),
        ] {
            assert_eq!(path(size, after), expected, "{size} after {after:?}");
        }
        // Each list reads its own key: an event position is no path, and a
        // path is no event position.
        let position = "30/00000000-0000-4000-8000-000000000000";
        let event = super::page_request::<SharedToolLifecycleEventKey>(2, position)
            .expect("an event position");
        assert_eq!(super::next_after(event.after.as_ref()), position);
        let no_position =
            super::page_request::<SharedToolLifecycleEventKey>(2, "reports.total").unwrap_err();
        assert_eq!(no_position.code(), Code::InvalidArgument);
        assert_eq!(super::next_after::<PrivateToolPath>(None), "");
    }

    // Catches: rolling-upgrade tokens that a previous-release peer cannot
    // decode, plain PageKey cursors refused on input, or cross-scope scoped
    // tokens mistakenly accepted as plain keys.
    #[test]
    fn rolling_page_requests_accept_both_scoped_tokens_and_plain_keys() {
        use coral_workspace::PrincipalId;

        let ws = "a0000000-0000-4000-8000-00000000000b";
        let agent_key = PrincipalId::parse("agent:00000000-0000-4000-8000-000000000001").unwrap();
        let agent_scope = format!("owner:{ws}:agents");
        let agent_prefix = format!("workspaces/{ws}/agents/");
        let rolling = super::RollingPageToken::new(&agent_scope, &agent_prefix);
        let emitted = rolling.next_page_token(Some(&agent_key)).unwrap();
        assert_eq!(
            emitted,
            super::page_token(&agent_scope, &format!("{agent_prefix}{agent_key}")).unwrap(),
            "emitted token stays readable by a previous-release peer"
        );
        assert_eq!(rolling.next_page_token::<PrincipalId>(None).unwrap(), "");
        for cursor in [emitted.as_str(), agent_key.as_str()] {
            let parsed = rolling.page_request::<PrincipalId>(5, cursor).unwrap();
            assert_eq!(
                (parsed.size.get(), parsed.after),
                (5, Some(agent_key.clone()))
            );
        }

        // Cross-scope and wrong-prefix legacy tokens fail closed rather than
        // falling through to plain PrincipalId/UserId/ToolKey parsing.
        let wrong_user = super::page_token(
            &format!("other:{ws}:agents"),
            &format!("{agent_prefix}{agent_key}"),
        )
        .unwrap();
        let wrong_collection = super::page_token("owner:workspaces", "Alpha").unwrap();
        let wrong_prefix = super::page_token(&agent_scope, &format!("users/{agent_key}")).unwrap();
        let empty_wire = super::page_token(&agent_scope, "").unwrap();
        for bad in [
            wrong_user.as_str(),
            wrong_collection.as_str(),
            wrong_prefix.as_str(),
            empty_wire.as_str(),
            "not an agent id",
        ] {
            let status = rolling.page_request::<PrincipalId>(5, bad).unwrap_err();
            assert_eq!(
                (status.code(), status.message()),
                (Code::InvalidArgument, "INVALID_ARGUMENT"),
                "{bad}"
            );
        }

        // A plain PrincipalId whose text happens to be valid base64 for a
        // non-scope JSON pair is read as a plain cursor, not misclassified as a
        // cross-scope token.
        for plain in [
            super::URL_SAFE_NO_PAD.encode(r#"["a","b"]"#),
            super::URL_SAFE_NO_PAD.encode(r#"["foo:bar","baz"]"#),
            super::URL_SAFE_NO_PAD.encode(r#"[ "owner:workspaces" , "Alpha" ]"#),
        ] {
            let key = PrincipalId::parse(&plain).unwrap();
            let parsed = rolling.page_request::<PrincipalId>(5, &plain).unwrap();
            assert_eq!(parsed.after, Some(key), "{plain}");
        }
    }

    #[test]
    fn rolling_page_requests_enforce_key_formats_and_page_limits() {
        use coral_catalog::{MAX_TOOL_LISTING_PAGE, ToolKey};
        use coral_workspace::{UserId, WorkspaceId};

        let ws = "a0000000-0000-4000-8000-00000000000b";
        let provider = "b0000000-0000-4000-8000-000000000013";
        let user = UserId::parse("user:ada").unwrap();
        let org_rolling = super::RollingPageToken::new(
            "owner:organizationMemberships",
            "organizationMemberships/",
        );
        let user_token = org_rolling.next_page_token(Some(&user)).unwrap();
        for cursor in [user_token.as_str(), "user:ada"] {
            let parsed = org_rolling.page_request::<UserId>(0, cursor).unwrap();
            assert_eq!((parsed.size.get(), parsed.after), (30, Some(user.clone())));
        }
        let tuple_user_text = super::URL_SAFE_NO_PAD.encode(r#"["a","b"]"#);
        let tuple_user = UserId::parse(&tuple_user_text).unwrap();
        assert_eq!(
            org_rolling
                .page_request::<UserId>(10, &tuple_user_text)
                .unwrap()
                .after,
            Some(tuple_user)
        );
        assert_eq!(
            org_rolling
                .page_request::<UserId>(101, "")
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );

        let workspace = WorkspaceId::parse(ws).unwrap();
        let ws_rolling =
            super::RollingPageToken::new("owner:organizationWorkspaces", "workspaces/");
        let ws_token = ws_rolling.next_page_token(Some(&workspace)).unwrap();
        for cursor in [ws_token.as_str(), ws] {
            let parsed = ws_rolling.page_request::<WorkspaceId>(10, cursor).unwrap();
            assert_eq!(parsed.after, Some(workspace.clone()));
        }
        assert_eq!(
            ws_rolling
                .page_request::<WorkspaceId>(10, "not-a-uuid")
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );

        let tool = ToolKey::parse("getForecast").unwrap();
        let tool_scope = format!("owner:workspaces/{ws}/providers/{provider}:tools");
        let default_tools = super::RollingPageToken::new(&tool_scope, "");
        let wide_tools = default_tools.with_limit(MAX_TOOL_LISTING_PAGE);
        let tool_token = wide_tools.next_page_token(Some(&tool)).unwrap();
        for cursor in [tool_token.as_str(), "getForecast"] {
            let parsed = wide_tools.page_request::<ToolKey>(1000, cursor).unwrap();
            assert_eq!(
                (parsed.size.get(), parsed.after),
                (1000, Some(tool.clone()))
            );
        }
        let tuple_tool = ToolKey::parse(&tuple_user_text).unwrap();
        assert_eq!(
            wide_tools
                .page_request::<ToolKey>(10, &tuple_user_text)
                .unwrap()
                .after,
            Some(tuple_tool)
        );
        assert_eq!(
            default_tools
                .page_request::<ToolKey>(101, "")
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );
        assert_eq!(
            wide_tools
                .page_request::<ToolKey>(10, "bad\0tool")
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );
    }

    /// Catches: a refusal that reads as retryable because an administration
    /// error wraps the error that refuses.
    #[test]
    fn an_administration_error_reports_what_it_wraps() {
        use coral_administration::Error as Administration;
        let reported = |status: tonic::Status| (status.code(), status.message().to_owned());
        let cases = [
            (
                Administration::Workspace(E::LastWorkspaceOwner),
                super::error(E::LastWorkspaceOwner),
            ),
            (
                Administration::Provider(coral_provider::Error::ProviderNotFound),
                crate::grpc::providers::error(coral_provider::Error::ProviderNotFound),
            ),
            (
                Administration::Tools(coral_tools::Error::PrivateToolExists),
                crate::grpc::authored_tools::error(coral_tools::Error::PrivateToolExists),
            ),
            (
                Administration::Policy(coral_policy::Error::ToolNotFound),
                crate::grpc::policies::error(coral_policy::Error::ToolNotFound),
            ),
            (
                Administration::Auth(coral_auth::Error::Organization(E::EmailHeld(
                    coral_workspace::UserId::parse("held").unwrap(),
                ))),
                super::auth_error(coral_auth::Error::Organization(E::EmailHeld(
                    coral_workspace::UserId::parse("held").unwrap(),
                ))),
            ),
        ];
        for (wrapped, alone) in cases {
            let label = format!("{wrapped:?}");
            let status = super::administration_error(wrapped);
            assert_ne!(status.code(), Code::Unavailable, "{label}");
            assert_eq!(reported(status), reported(alone), "{label}");
        }
        for (wrapped, alone) in [
            (
                Administration::Database(coral_db::Error::WriterBusy),
                crate::grpc::status::unavailable(),
            ),
            (
                Administration::Auth(coral_auth::Error::Database(coral_db::Error::WriterBusy)),
                super::auth_error(coral_auth::Error::Database(coral_db::Error::WriterBusy)),
            ),
            (
                Administration::Auth(coral_auth::Error::CorruptData("bad".into())),
                super::auth_error(coral_auth::Error::CorruptData("bad".into())),
            ),
        ] {
            let label = format!("{wrapped:?}");
            let status = super::administration_error(wrapped);
            assert_eq!(status.code(), Code::Unavailable, "{label}");
            assert_eq!(reported(status), reported(alone), "{label}");
        }
    }

    /// Reef names these reasons in management forms (`apps/reef/app/lib/management.server.ts`).
    #[test]
    fn workspace_errors_keep_the_reasons_reef_explains() {
        let cases = [
            (
                E::AmbiguousEmail,
                Code::FailedPrecondition,
                "AMBIGUOUS_EMAIL",
            ),
            (
                E::EmailAdmissionOff,
                Code::FailedPrecondition,
                "NOT_ALLOWED_BY_SIGN_IN",
            ),
            (
                E::EmailChangesOff,
                Code::FailedPrecondition,
                "NOT_ALLOWED_BY_SIGN_IN",
            ),
            (
                E::ProfileNameChangesOff,
                Code::FailedPrecondition,
                "NOT_ALLOWED_BY_SIGN_IN",
            ),
            (
                E::ProfileManagedByDirectory,
                Code::FailedPrecondition,
                "PROFILE_MANAGED_BY_DIRECTORY",
            ),
            (
                E::DirectoryManagedUserActive,
                Code::FailedPrecondition,
                "DIRECTORY_MANAGED_USER_ACTIVE",
            ),
            (
                E::WorkspaceArchived,
                Code::FailedPrecondition,
                "WORKSPACE_ARCHIVED",
            ),
            (
                E::RequestAlreadyApplied,
                Code::FailedPrecondition,
                "REQUEST_ALREADY_APPLIED",
            ),
            (
                E::LastWorkspaceOwner,
                Code::FailedPrecondition,
                "LAST_WORKSPACE_OWNER",
            ),
            (
                E::OwnerTransferRequired,
                Code::FailedPrecondition,
                "OWNER_TRANSFER_REQUIRED",
            ),
            (
                E::OwnerTargetNotEnabled,
                Code::FailedPrecondition,
                "OWNER_TARGET_NOT_ENABLED",
            ),
            (E::WorkspaceNotFound, Code::NotFound, "NOT_FOUND"),
            (
                E::OrganizationMembershipNotFound,
                Code::NotFound,
                "NOT_FOUND",
            ),
            (
                E::LastOrganizationOwner,
                Code::FailedPrecondition,
                "LAST_ORGANIZATION_OWNER",
            ),
            (
                E::MemberTargetNotEnabled,
                Code::FailedPrecondition,
                "MEMBER_TARGET_NOT_ENABLED",
            ),
            (E::AccessRemovalMismatch, Code::Internal, "INTERNAL"),
            (
                E::PermissionDenied(coral_workspace::Denial::WorkspaceOwnerRequired),
                Code::PermissionDenied,
                "PERMISSION_DENIED",
            ),
            (E::EtagMismatch, Code::Aborted, "ETAG_MISMATCH"),
            (
                E::InvalidAgentCredential,
                Code::Unauthenticated,
                "UNAUTHENTICATED",
            ),
        ];
        for (failure, code, reason) in cases {
            let label = format!("{failure:?}");
            let status = super::error(failure);
            assert_eq!((status.code(), status.message()), (code, reason), "{label}");
        }
    }
}
