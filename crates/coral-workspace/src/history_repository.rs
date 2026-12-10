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
    let user =
        enabled_organization_member("invoker_user", Expr::col(principal.clone())).and(membership);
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

/// Whether `user` holds an enabled, non-removed Organization Membership.
fn enabled_organization_member(alias: &'static str, user: SimpleExpr) -> SimpleExpr {
    use coral_db::col;
    Expr::exists(
        Query::select()
            .expr(Expr::val(1_i64))
            .from_as(
                Alias::new("organization_authority_records"),
                Alias::new(alias),
            )
            .and_where(col(alias, "user_id").eq(user))
            .and_where(col(alias, "enabled").eq(1_i64))
            .and_where(col(alias, "upstream_disabled").eq(0_i64))
            .and_where(col(alias, "removed").eq(0_i64))
            .to_owned(),
    )
}

/// Owning-repository column references identifying a row's Workspace and
/// invoking Principal.
#[derive(Clone, Debug)]
pub struct ActionColumns {
    /// Workspace identifier column.
    pub workspace: sea_query::ColumnRef,
    /// Invoking Principal identifier column.
    pub principal: sea_query::ColumnRef,
    /// Invoking Principal kind column (`"user"` or `"agent"`).
    pub kind: sea_query::ColumnRef,
}

/// The one audience rule for Required Actions: an enabled Organization Member
/// sees their own Runs in Workspaces they belong to, and Agent Runs in
/// Workspaces they own.
fn action_audience(observer: SimpleExpr, columns: &ActionColumns) -> SimpleExpr {
    use coral_db::col;
    let membership = |owner_only: bool| {
        let mut select = Query::select();
        select
            .expr(Expr::val(1_i64))
            .from_as(
                Alias::new("workspace_memberships"),
                Alias::new("audience_membership"),
            )
            .and_where(
                col("audience_membership", "workspace_id").eq(Expr::col(columns.workspace.clone())),
            )
            .and_where(col("audience_membership", "user_id").eq(observer.clone()));
        if owner_only {
            select.and_where(
                col("audience_membership", "role").eq(crate::WorkspaceRole::Owner.as_storage_str()),
            );
        }
        Expr::exists(select)
    };
    let own = Expr::col(columns.kind.clone())
        .eq(crate::PrincipalKind::User.as_storage_str())
        .and(Expr::col(columns.principal.clone()).eq(observer.clone()))
        .and(membership(false));
    let owned_agent = Expr::col(columns.kind.clone())
        .eq(crate::PrincipalKind::Agent.as_storage_str())
        .and(membership(true));
    enabled_organization_member("audience_observer", observer).and(own.or(owned_agent))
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
    if authority.include_owned_agents {
        let audience = action_audience(
            Expr::val(authority.user.as_str()),
            &ActionColumns {
                workspace: workspace.clone(),
                principal,
                kind,
            },
        );
        if let Some(id) = &authority.workspace {
            audience.and(Expr::col(workspace).eq(id.to_string()))
        } else {
            audience
        }
    } else {
        let own = Expr::col(principal)
            .eq(authority.principal.id().as_str())
            .and(Expr::col(kind).eq(authority.principal.kind().as_storage_str()));
        own.and(accessible_workspaces(authority, workspace))
    }
}

/// Joins every User in `users` who can see the row's Required Action under
/// the same audience rule that [`authorizes`] applies when
/// `action_history_authority_in_transaction` authorizes one User.
///
/// The joined User's identity is available as `(observer_alias, "user_id")`.
/// Callers with an empty `users` slice should short-circuit before running the
/// query.
pub fn join_action_observers(
    query: &mut SelectStatement,
    system: coral_db::DatabaseSystem,
    users: &[&crate::UserId],
    observer_alias: &'static str,
    columns: &ActionColumns,
) {
    use coral_db::col;
    let user_ids_json = serde_json::Value::Array(
        users
            .iter()
            .map(|user| serde_json::Value::String(user.as_str().to_owned()))
            .collect(),
    )
    .to_string();
    let listed_user = match system {
        coral_db::DatabaseSystem::Sqlite => Expr::cust_with_values(
            format!(r#""{observer_alias}"."user_id" IN (SELECT value FROM json_each(?))"#),
            [user_ids_json],
        ),
        coral_db::DatabaseSystem::Postgres => Expr::cust_with_values(
            format!(
                r#""{observer_alias}"."user_id" IN (SELECT jsonb_array_elements_text(CAST($1 AS jsonb)))"#
            ),
            [user_ids_json],
        ),
    };
    let audience = action_audience(col(observer_alias, "user_id"), columns);
    query.join_as(
        sea_query::JoinType::InnerJoin,
        Alias::new("workspace_memberships"),
        Alias::new(observer_alias),
        col(observer_alias, "workspace_id")
            .eq(Expr::col(columns.workspace.clone()))
            .and(listed_user)
            .and(audience),
    );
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
