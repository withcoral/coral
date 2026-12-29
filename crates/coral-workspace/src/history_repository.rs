//! Narrow repository facet for authorized cross-Workspace history queries.
//! Only owning repositories compose SQL with this facet. Domains receive typed history.
use crate::HistoryAuthority;
use coral_db::UnixNanos;
use sea_query::{Alias, Expr, ExprTrait as _, Query, SelectStatement, SimpleExpr};

/// Safe label for the Workspace of independently authorized history.
#[must_use]
pub fn workspace_label(workspace: sea_query::ColumnRef) -> sea_query::SimpleExpr {
    Expr::SubQuery(
        None,
        Box::new(sea_query::SubQueryStatement::SelectStatement(
            Query::select()
                .column((Alias::new("history_workspace"), Alias::new("display_name")))
                .from_as(
                    Alias::new("workspace_records"),
                    Alias::new("history_workspace"),
                )
                .and_where(
                    Expr::col((Alias::new("history_workspace"), Alias::new("id")))
                        .eq(Expr::col(workspace)),
                )
                .to_owned(),
        )),
    )
}

/// Safe retained Agent label for independently authorized Agent history. Deleted Agents
/// retain attribution; this never reads a User profile or grants directory access.
#[must_use]
pub fn agent_label(
    workspace: sea_query::ColumnRef,
    principal: sea_query::ColumnRef,
) -> sea_query::SimpleExpr {
    Expr::SubQuery(
        None,
        Box::new(sea_query::SubQueryStatement::SelectStatement(
            Query::select()
                .column((Alias::new("history_agent"), Alias::new("display_name")))
                .from_as(Alias::new("workspace_agents"), Alias::new("history_agent"))
                .and_where(
                    Expr::col((Alias::new("history_agent"), Alias::new("workspace_id")))
                        .eq(Expr::col(workspace)),
                )
                .and_where(
                    Expr::col((Alias::new("history_agent"), Alias::new("id")))
                        .eq(Expr::col(principal)),
                )
                .to_owned(),
        )),
    )
}

/// Upcoming Registration expiry for independently authorized Agent work. This
/// is scheduling evidence, not authority; Users have no Registration deadline.
#[must_use]
pub fn invoker_deadline(
    workspace: sea_query::ColumnRef,
    principal: sea_query::ColumnRef,
    kind: sea_query::ColumnRef,
) -> sea_query::SimpleExpr {
    let col = |name: &str| Expr::col((Alias::new("deadline_registration"), Alias::new(name)));
    Expr::SubQuery(
        None,
        Box::new(sea_query::SubQueryStatement::SelectStatement(
            Query::select()
                .expr(col("expires_at_unix_nanos"))
                .from_as(
                    Alias::new("agent_registrations"),
                    Alias::new("deadline_registration"),
                )
                .and_where(Expr::col(kind).eq("agent"))
                .and_where(col("workspace_id").eq(Expr::col(workspace)))
                .and_where(col("agent_id").eq(Expr::col(principal)))
                .to_owned(),
        )),
    )
}

/// A User who is neither removed nor disabled upstream. `record` is the alias
/// of an `organization_authority_records` row.
fn active_user(record: &str) -> SimpleExpr {
    coral_db::col(record, "upstream_disabled")
        .eq(0_i64)
        .and(coral_db::col(record, "removed").eq(0_i64))
}

/// Current execution authority facts for a retained invoking Principal. This
/// does not authorize the observer; `restrict` must independently scope history.
#[must_use]
pub fn invoker_active(
    workspace: sea_query::ColumnRef,
    principal: sea_query::ColumnRef,
    kind: sea_query::ColumnRef,
    now: UnixNanos,
) -> sea_query::SimpleExpr {
    use coral_db::col;
    let active_workspace = Expr::exists(
        Query::select()
            .expr(Expr::val(1_i64))
            .from_as(
                Alias::new("workspace_records"),
                Alias::new("active_workspace"),
            )
            .and_where(col("active_workspace", "id").eq(Expr::col(workspace.clone())))
            .and_where(col("active_workspace", "state").eq("active"))
            .to_owned(),
    );
    let membership = Expr::exists(
        Query::select()
            .expr(Expr::val(1_i64))
            .from_as(
                Alias::new("workspace_memberships"),
                Alias::new("invoker_membership"),
            )
            .and_where(col("invoker_membership", "workspace_id").eq(Expr::col(workspace.clone())))
            .and_where(col("invoker_membership", "user_id").eq(Expr::col(principal.clone())))
            .to_owned(),
    );
    let user = Expr::exists(
        Query::select()
            .expr(Expr::val(1_i64))
            .from_as(
                Alias::new("organization_authority_records"),
                Alias::new("invoker_user"),
            )
            .and_where(col("invoker_user", "user_id").eq(Expr::col(principal.clone())))
            .and_where(active_user("invoker_user"))
            .and_where(membership)
            .to_owned(),
    );
    let registration = Expr::exists(
        Query::select()
            .expr(Expr::val(1_i64))
            .from_as(
                Alias::new("agent_registrations"),
                Alias::new("invoker_registration"),
            )
            .and_where(col("invoker_registration", "workspace_id").eq(Expr::col(workspace.clone())))
            .and_where(col("invoker_registration", "agent_id").eq(Expr::col(principal.clone())))
            .and_where(col("invoker_registration", "enabled").eq(1_i64))
            .and_where(
                col("invoker_registration", "expires_at_unix_nanos")
                    .is_null()
                    .or(col("invoker_registration", "expires_at_unix_nanos").gt(now)),
            )
            .to_owned(),
    );
    let agent = Expr::exists(
        Query::select()
            .expr(Expr::val(1_i64))
            .from_as(Alias::new("workspace_agents"), Alias::new("invoker_agent"))
            .and_where(col("invoker_agent", "workspace_id").eq(Expr::col(workspace)))
            .and_where(col("invoker_agent", "id").eq(Expr::col(principal)))
            .and_where(col("invoker_agent", "deleted").eq(0_i64))
            .and_where(col("invoker_agent", "state").eq("enabled"))
            .and_where(registration)
            .to_owned(),
    );
    active_workspace.and(
        Expr::col(kind.clone())
            .eq("user")
            .and(user)
            .or(Expr::col(kind).eq("agent").and(agent)),
    )
}

/// Whether the retained invoking Principal is a User who holds the Owner role
/// in the Workspace now. It is a fact for the invoker's own policy: it does
/// not say the invoker can still act, which [`invoker_active`] decides, and it
/// does not authorize the observer.
#[must_use]
pub fn invoker_is_owner(
    workspace: sea_query::ColumnRef,
    principal: sea_query::ColumnRef,
    kind: sea_query::ColumnRef,
) -> SimpleExpr {
    use coral_db::col;
    Expr::col(kind)
        .eq(crate::PrincipalKind::User.as_storage_str())
        .and(Expr::exists(
            Query::select()
                .expr(Expr::val(1_i64))
                .from_as(
                    Alias::new("workspace_memberships"),
                    Alias::new("owner_membership"),
                )
                .and_where(col("owner_membership", "workspace_id").eq(Expr::col(workspace)))
                .and_where(col("owner_membership", "user_id").eq(Expr::col(principal)))
                .and_where(
                    col("owner_membership", "role")
                        .eq(crate::WorkspaceRole::Owner.as_storage_str()),
                )
                .to_owned(),
        ))
}

/// The Owner branch of the human action queue for all current Members.
/// Join on Workspace identity and restrict the Run to an Agent. `updated_at`
/// is the Membership's, so it differs after any change of role.
#[must_use]
pub fn action_owners() -> SelectStatement {
    use coral_db::col;
    Query::select()
        .expr_as(col("m", "workspace_id"), Alias::new("workspace_id"))
        .expr_as(col("m", "user_id"), Alias::new("user_id"))
        .expr_as(col("m", "updated_at_unix_nanos"), Alias::new("updated_at"))
        .from_as(Alias::new("workspace_memberships"), Alias::new("m"))
        .join_as(
            sea_query::JoinType::InnerJoin,
            Alias::new("organization_authority_records"),
            Alias::new("o"),
            col("m", "user_id").eq(col("o", "user_id")),
        )
        .and_where(col("m", "role").eq(crate::WorkspaceRole::Owner.as_storage_str()))
        .and_where(active_user("o"))
        .to_owned()
}

/// Restricts an owning repository's selection to the exact Principal and currently
/// authorized Workspaces. Call in the same snapshot that resolved `authority`.
/// Column names are supplied by the owning repository; Workspace storage stays here.
pub fn restrict(
    query: &mut SelectStatement,
    authority: &HistoryAuthority,
    workspace: sea_query::ColumnRef,
    principal: sea_query::ColumnRef,
    kind: sea_query::ColumnRef,
) {
    query.and_where(authorizes(authority, workspace, principal, kind));
}

/// Whether `authority` sees the row, as [`restrict`] decides. Test it on a row
/// already found by its key, so the row's own index serves the lookup.
#[must_use]
pub fn authorizes(
    authority: &HistoryAuthority,
    workspace: sea_query::ColumnRef,
    principal: sea_query::ColumnRef,
    kind: sea_query::ColumnRef,
) -> SimpleExpr {
    let own = Expr::col(principal)
        .eq(authority.principal.id().as_str())
        .and(Expr::col(kind.clone()).eq(authority.principal.kind().as_storage_str()));
    let principal = if authority.include_owned_agents {
        let owned = Query::select()
            .column(Alias::new("workspace_id"))
            .from(Alias::new("workspace_memberships"))
            .and_where(Expr::col(Alias::new("user_id")).eq(authority.user.as_str()))
            .and_where(
                Expr::col(Alias::new("role")).eq(crate::WorkspaceRole::Owner.as_storage_str()),
            )
            .to_owned();
        own.or(Expr::col(kind)
            .eq("agent")
            .and(Expr::col(workspace.clone()).in_subquery(owned)))
    } else {
        own
    };
    principal.and(accessible_workspaces(authority, workspace))
}

/// As [`restrict`], for rows only a User can own, such as private Account connections.
pub fn restrict_user_rows(
    query: &mut SelectStatement,
    authority: &HistoryAuthority,
    workspace: sea_query::ColumnRef,
    user: sea_query::ColumnRef,
) {
    query.and_where(
        if authority.principal.kind() == crate::PrincipalKind::User {
            Expr::col(user).eq(authority.principal.id().as_str())
        } else {
            Expr::val(1_i64).eq(0_i64)
        },
    );
    query.and_where(accessible_workspaces(authority, workspace));
}

fn accessible_workspaces(
    authority: &HistoryAuthority,
    workspace: sea_query::ColumnRef,
) -> SimpleExpr {
    if let Some(id) = &authority.workspace {
        Expr::col(workspace).eq(id.to_string())
    } else {
        let accessible = Query::select()
            .column(Alias::new("workspace_id"))
            .from(Alias::new("workspace_memberships"))
            .and_where(Expr::col(Alias::new("user_id")).eq(authority.user.as_str()))
            .to_owned();
        Expr::col(workspace).in_subquery(accessible)
    }
}
