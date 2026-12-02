//! An Organization Owner's invite by email and change of an email.

use coral_db::UnixNanos;
use coral_test_support::TestDatabase;
use sea_query::{Alias, Expr, ExprTrait as _, Query};

use crate::tests::at_version;
use crate::{
    AccessRemovalTarget, AuthenticatedUser, ChangeContext, EmailChanges, Error, IfMatch,
    Invitations, OrganizationLifecycleAction as Action, OrganizationMembership, OrganizationModule,
    OrganizationRole, RequestId, TraceId, UserId, UserProfile, WorkspaceModule,
};

type Outcome = Result<OrganizationMembership, Error>;

fn user(id: &str) -> UserId {
    UserId::parse(id).unwrap()
}

fn context(id: &str, role: OrganizationRole) -> ChangeContext {
    ChangeContext::new(
        AuthenticatedUser::organization_member(user(id), role),
        UnixNanos::new(10),
        TraceId::parse(&"b".repeat(32)).unwrap(),
    )
}

struct Fixture {
    database: TestDatabase,
    organization: OrganizationModule,
    owner: ChangeContext,
}

impl Fixture {
    async fn new() -> Self {
        let database = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
        let organization = OrganizationModule::new(database.database());
        let owner = context("owner", OrganizationRole::Owner);
        organization.provision_login(&owner).await.unwrap();
        Self {
            database,
            organization,
            owner,
        }
    }

    async fn invite_as(
        &self,
        actor: &ChangeContext,
        request: &RequestId,
        email: &str,
        invitations: Invitations,
        id: &str,
    ) -> Outcome {
        let database = self.database.database();
        let mut tx = database.begin().await.unwrap();
        let invited = OrganizationModule::create_member_from_email_in_transaction(
            &mut tx,
            actor,
            request,
            &user(id),
            email,
            invitations,
        )
        .await?;
        tx.commit().await.unwrap();
        Ok(invited)
    }

    async fn invite(&self, id: &str, email: &str) -> Outcome {
        let request = RequestId::generate();
        self.invite_as(&self.owner, &request, email, Invitations::On, id)
            .await
    }

    async fn change_as(
        &self,
        actor: &ChangeContext,
        id: &str,
        if_match: &IfMatch,
        email: &str,
        changes: EmailChanges,
    ) -> Outcome {
        self.organization
            .change_email(actor, &user(id), if_match, email, changes)
            .await
    }

    async fn change(&self, id: &str, if_match: &IfMatch, email: &str) -> Outcome {
        self.change_as(&self.owner, id, if_match, email, EmailChanges::On)
            .await
    }

    async fn remove(&self, id: &str, if_match: &IfMatch) {
        let user = user(id);
        let target = AccessRemovalTarget::OrganizationMember {
            user: &user,
            if_match,
            transfer_to: None,
        };
        let workspaces = WorkspaceModule::new(self.database.database());
        crate::tests::remove_access(&workspaces, &self.owner, target)
            .await
            .unwrap();
    }

    /// Every Membership with its profile, and the actor, target and action of
    /// every Event.
    async fn kept(
        &self,
    ) -> (
        Vec<(OrganizationMembership, UserProfile)>,
        Vec<(UserId, UserId, Action)>,
    ) {
        let actor = self.owner.actor();
        let members = self.organization.list_memberships(actor).await.unwrap();
        let events = self
            .organization
            .list_lifecycle_events(actor)
            .await
            .unwrap();
        let events = events
            .into_iter()
            .map(|event| (event.actor_user_id, event.target_user_id, event.action))
            .collect();
        (members, events)
    }

    /// The stored email and `email_verified` of a User's profile.
    async fn email(&self, id: &str) -> (Option<String>, Option<i64>) {
        let columns = ["email", "email_verified"].map(Alias::new);
        let select = Query::select()
            .columns(columns)
            .from(Alias::new("user_profiles"))
            .and_where(Expr::col(Alias::new("user_id")).eq(id))
            .to_owned();
        let database = self.database.database();
        database.fetch_optional(select).await.unwrap().unwrap()
    }
}

// Catches: an invite that leaves the User disabled or an Owner, stores the
// email untrimmed or marks it verified, or records no Event by the Owner.
#[tokio::test]
async fn an_invite_makes_an_enabled_member_whose_email_no_one_verified() {
    let fixture = Fixture::new().await;

    let invited = fixture.invite("ada", "  Ada@Example.test ").await.unwrap();

    assert_eq!(invited.user_id(), &user("ada"));
    assert_eq!(invited.role(), OrganizationRole::Member);
    assert!(invited.enabled());
    assert_eq!(
        fixture.email("ada").await,
        (Some("Ada@Example.test".into()), None)
    );
    let (_, events) = fixture.kept().await;
    assert!(events.contains(&(user("owner"), user("ada"), Action::Created)));
}

// Catches: an email that a current member, enabled or disabled, holds given to
// a second one by an invite or a change; a comparison that minds spaces or
// ASCII case; and a removed User's email that still counts.
#[tokio::test]
async fn an_email_that_a_current_member_holds_is_refused_and_names_them() {
    let fixture = Fixture::new().await;
    fixture.invite("other", "other@example.test").await.unwrap();
    fixture
        .invite("enabled", "Held-1@Example.test")
        .await
        .unwrap();
    fixture
        .invite("disabled", "Held-2@Example.test")
        .await
        .unwrap();
    fixture
        .invite("suspended", "Held-3@Example.test")
        .await
        .unwrap();
    let disabled = &user("disabled");
    let organization = &fixture.organization;
    organization
        .set_enabled(&fixture.owner, disabled, &at_version(1), false)
        .await
        .unwrap();
    let database = fixture.database.database();
    let mut tx = database.begin().await.unwrap();
    OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
        .await
        .unwrap();
    OrganizationModule::set_upstream_disabled_in_transaction(
        &mut tx,
        &user("suspended"),
        true,
        UnixNanos::new(15),
        fixture.owner.trace_id(),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let before = fixture.kept().await;

    for (holder, written) in [
        ("enabled", " held-1@EXAMPLE.test"),
        ("disabled", "HELD-2@example.test "),
        ("suspended", " held-3@example.TEST "),
    ] {
        let invited = fixture.invite("second", written).await;
        let changed = fixture.change("other", &at_version(1), written).await;
        for (operation, outcome) in [("invite", invited), ("change", changed)] {
            let named = matches!(&outcome, Err(Error::EmailHeld(named)) if named == &user(holder));
            assert!(named, "{holder} {operation}: {outcome:?}");
        }
    }
    assert_eq!(fixture.kept().await, before, "a refusal changes nothing");

    // A removed User holds nothing: the invite makes another User.
    fixture.remove("enabled", &at_version(1)).await;
    fixture
        .invite("returning", "held-1@example.test")
        .await
        .unwrap();
}

// Catches: an invite or a change of email without Owner authority, in a
// deployment that does not allow it, with a text that is not an email, on a
// stale or removed Membership, or a second time for one request; and a refused
// one that writes a Membership, a profile or an Event.
#[tokio::test]
async fn refusals_of_an_invite_and_an_email_change_change_nothing() {
    let fixture = Fixture::new().await;
    let (owner, member) = (&fixture.owner, &context("member", OrganizationRole::Member));
    let disabled_owner = &context("disabled-owner", OrganizationRole::Owner);
    let gone_actor = &context("gone", OrganizationRole::Owner);
    let unknown_actor = &context("stranger", OrganizationRole::Owner);
    let org = &fixture.organization;
    org.provision_login(member).await.unwrap();
    org.provision_login(disabled_owner).await.unwrap();
    org.set_enabled(owner, &user("disabled-owner"), &at_version(1), false)
        .await
        .unwrap();
    let (replayed, request) = (RequestId::generate(), RequestId::generate());
    fixture
        .invite_as(
            owner,
            &replayed,
            "first@example.test",
            Invitations::On,
            "first",
        )
        .await
        .unwrap();
    fixture.invite("gone", "gone@example.test").await.unwrap();
    fixture.remove("gone", &at_version(1)).await;
    let before = fixture.kept().await;
    let (on, ada) = (Invitations::On, "ada@example.test");
    let invite = async |actor: &ChangeContext, request: &RequestId, invitations| {
        fixture
            .invite_as(actor, request, ada, invitations, "x")
            .await
    };
    let change = async |actor: &ChangeContext, id: &str, version, changes| {
        let new = "new@example.test";
        fixture
            .change_as(actor, id, &at_version(version), new, changes)
            .await
    };
    let (off, allowed) = (EmailChanges::Off, EmailChanges::On);

    // Each refusal by its exact variant, as `Debug` writes it.
    for (actor, denial) in [
        (member, "OrganizationOwnerRequired"),
        (disabled_owner, "OrganizationOwnerRequired"),
        (gone_actor, "NoOrganizationMembership"),
        (unknown_actor, "NoOrganizationMembership"),
    ] {
        for outcome in [
            invite(actor, &request, on).await,
            change(actor, "first", 1, allowed).await,
        ] {
            assert_eq!(
                format!("{outcome:?}"),
                format!("Err(PermissionDenied({denial}))")
            );
        }
    }
    let refusals = [
        (
            invite(owner, &request, Invitations::Off).await,
            "InvitationsOff",
        ),
        (invite(owner, &replayed, on).await, "RequestAlreadyApplied"),
        (change(owner, "first", 1, off).await, "EmailChangesOff"),
        (
            change(owner, "first", 2, allowed).await,
            "OrganizationAuthorityConflict",
        ),
        (
            change(owner, "gone", 2, allowed).await,
            "OrganizationMembershipNotFound",
        ),
        (
            change(owner, "nobody", 1, allowed).await,
            "OrganizationMembershipNotFound",
        ),
    ];
    for (outcome, expected) in refusals {
        assert_eq!(format!("{outcome:?}"), format!("Err({expected})"));
    }
    let long = format!("{}@example.test", "a".repeat(310));
    for text in [
        "  ",
        "ada.example.test",
        "@example.test",
        "ada@",
        "a@b@example.test",
        "ada lovelace@example.test",
        "ada@exa\u{7}mple.test",
        &long,
    ] {
        let invited = fixture.invite_as(owner, &request, text, on, "x").await;
        let changed = fixture.change("first", &at_version(1), text).await;
        for outcome in [invited, changed] {
            assert!(
                matches!(outcome, Err(Error::InvalidInput(_))),
                "{text:?}: {outcome:?}"
            );
        }
    }
    assert_eq!(fixture.kept().await, before, "a refusal changes nothing");
}

// Catches: an email change that keeps the old email held, drops the User's
// name or disablement state, leaves the etag where it was, records no Event,
// or writes when nothing changes.
#[tokio::test]
async fn an_email_change_raises_the_membership_version_and_frees_the_old_email() {
    let fixture = Fixture::new().await;
    let invited = fixture.invite("ada", "ada@example.test").await.unwrap();
    let database = fixture.database.database();
    let mut tx = database.begin().await.unwrap();
    OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
        .await
        .unwrap();
    OrganizationModule::refresh_profile_in_transaction(
        &mut tx,
        &user("ada"),
        crate::VerifiedUserProfile::new(
            Some("Ada Lovelace"),
            Some("ada@example.test"),
            Some(true),
            None,
        ),
        UnixNanos::new(12),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    fixture
        .organization
        .set_enabled(&fixture.owner, &user("ada"), &at_version(1), false)
        .await
        .unwrap();

    let changed = fixture
        .change("ada", &at_version(2), " Ada@New.test ")
        .await
        .unwrap();

    assert_eq!(
        changed.version(),
        invited.version().next().unwrap().next().unwrap()
    );
    assert!(changed.manually_disabled());
    assert_eq!(
        fixture.email("ada").await,
        (Some("Ada@New.test".into()), None)
    );
    let (members, events) = fixture.kept().await;
    let ada_profile = &members
        .iter()
        .find(|(m, _)| m.user_id() == &user("ada"))
        .unwrap()
        .1;
    assert_eq!(ada_profile.name.as_deref(), Some("Ada Lovelace"));
    assert!(events.contains(&(user("owner"), user("ada"), Action::EmailUpdated)));
    // The same email again writes nothing; another spelling of it is a change.
    let before = fixture.kept().await;
    assert_eq!(
        fixture
            .change("ada", &at_version(3), "Ada@New.test")
            .await
            .unwrap(),
        changed
    );
    assert_eq!(fixture.kept().await, before);
    let respelled = fixture
        .change("ada", &at_version(3), "ada@new.test")
        .await
        .unwrap();
    assert_eq!(respelled.version(), changed.version().next().unwrap());
    fixture.invite("bea", "ada@example.test").await.unwrap();
}
