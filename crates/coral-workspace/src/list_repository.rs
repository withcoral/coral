//! The rows a list reads about, named as a set. A list reads what it shows
//! about its rows (profiles, Organization Memberships) from tables other than
//! its own. It names the set of its rows here, and the repository of each
//! such table selects that set with a subquery: the list then sends one
//! statement for each table, however many rows it has. A row's concurrency
//! metadata is on the row itself, so the list's own statement reads it.
use sea_query::SelectStatement;

/// The Users a list reads profiles or Organization Memberships for.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Users {
    /// The Users with a current Organization Membership.
    OrganizationMembers,
    /// The Users with a removed Organization Membership (`removed = 1`).
    RemovedOrganizationMembers,
}

impl Users {
    /// Selects the User ids of the set, in one column.
    pub(crate) fn ids(self) -> SelectStatement {
        match self {
            Self::OrganizationMembers => crate::organization::current_member_ids(),
            Self::RemovedOrganizationMembers => crate::organization::removed_member_ids(),
        }
    }
}
