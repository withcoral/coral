//! An Organization Owner's creation of a Member from an email and change of an email.

use coral_db::UnixNanos;
use coral_test_support::{TestDatabase, trace};
use sea_query::{Alias, Expr, ExprTrait as _, Query};

use crate::tests::at_version;
use crate::{
    AccessRemovalTarget, AuthenticatedUser, ChangeContext, EmailAdmission, EmailChanges, Error,
    FirstOwnerProfile, IfMatch, InviteMode, OrganizationLifecycleAction as Action,
    OrganizationMembership, OrganizationModule, OrganizationRole, RequestId, TraceId, UserId,
    UserProfile, WorkspaceModule,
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

    async fn create_as(
        &self,
        actor: &ChangeContext,
        request: &RequestId,
        email: &str,
        admission: EmailAdmission,
        id: &str,
    ) -> Outcome {
        let database = self.database.database();
        let mut tx = database.begin().await.unwrap();
        let (created, _profile) = OrganizationModule::create_member_from_email_in_transaction(
            &mut tx,
            actor,
            request,
            &user(id),
            email,
            admission,
        )
        .await?;
        tx.commit().await.unwrap();
        Ok(created)
    }

    async fn create(&self, id: &str, email: &str) -> Outcome {
        let request = RequestId::generate();
        self.create_as(&self.owner, &request, email, EmailAdmission::On, id)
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
        let (membership, profile) = self
            .organization
            .change_email(actor, &user(id), if_match, email, changes)
            .await?;
        assert_eq!(profile.email.as_deref(), Some(email.trim()));
        Ok(membership)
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
        let members = crate::tests::list_organization_memberships(&self.organization, actor)
            .await
            .unwrap();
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

// Catches: creating a Member from an email that leaves the User disabled or an
// Owner, stores the email untrimmed or marks it verified, or records no Event
// by the Owner.
#[tokio::test]
async fn creating_from_email_makes_an_enabled_member_whose_email_no_one_verified() {
    let fixture = Fixture::new().await;

    let created = fixture.create("ada", "  Ada@Example.test ").await.unwrap();

    assert_eq!(created.user_id(), &user("ada"));
    assert_eq!(created.role(), OrganizationRole::Member);
    assert!(created.enabled());
    assert_eq!(
        fixture.email("ada").await,
        (Some("Ada@Example.test".into()), None)
    );
    let (_, events) = fixture.kept().await;
    assert!(events.contains(&(user("owner"), user("ada"), Action::Created)));
}

// Catches: an email that a current member, enabled or disabled, holds given to
// a second one by creation or change; a comparison that minds spaces or ASCII
// case; and a removed User's email that still counts.
#[tokio::test]
async fn an_email_that_a_current_member_holds_is_refused_and_names_them() {
    let fixture = Fixture::new().await;
    fixture.create("other", "other@example.test").await.unwrap();
    fixture
        .create("enabled", "Held-1@Example.test")
        .await
        .unwrap();
    fixture
        .create("suspended", "Held-2@Example.test")
        .await
        .unwrap();
    crate::tests::set_upstream_disabled(&fixture.database.database(), &user("suspended"), true)
        .await;
    let before = fixture.kept().await;

    for (holder, written) in [
        ("enabled", " held-1@EXAMPLE.test"),
        ("suspended", " held-2@example.TEST "),
    ] {
        let created = fixture.create("second", written).await;
        let changed = fixture.change("other", &at_version(1), written).await;
        for (operation, outcome) in [("create", created), ("change", changed)] {
            let named = matches!(&outcome, Err(Error::EmailHeld(named)) if named == &user(holder));
            assert!(named, "{holder} {operation}: {outcome:?}");
        }
    }
    assert_eq!(fixture.kept().await, before, "a refusal changes nothing");

    // A removed User holds nothing: creating from that email makes another User.
    fixture.remove("enabled", &at_version(1)).await;
    fixture
        .create("returning", "held-1@example.test")
        .await
        .unwrap();
}

// Catches: creating from email or changing an email without Owner authority, in
// a deployment that does not allow it, with a text that is not an email, on a
// stale or removed Membership, or a second time for one request; and a refused
// call that writes a Membership, a profile or an Event.
#[tokio::test]
async fn refusals_of_creating_from_email_and_changing_email_change_nothing() {
    let fixture = Fixture::new().await;
    let (owner, member) = (&fixture.owner, &context("member", OrganizationRole::Member));
    let disabled_owner = &context("disabled-owner", OrganizationRole::Owner);
    let gone_actor = &context("gone", OrganizationRole::Owner);
    let unknown_actor = &context("stranger", OrganizationRole::Owner);
    let org = &fixture.organization;
    org.provision_login(member).await.unwrap();
    org.provision_login(disabled_owner).await.unwrap();
    crate::tests::set_upstream_disabled(
        &fixture.database.database(),
        &user("disabled-owner"),
        true,
    )
    .await;
    let (replayed, request) = (RequestId::generate(), RequestId::generate());
    fixture
        .create_as(
            owner,
            &replayed,
            "first@example.test",
            EmailAdmission::On,
            "first",
        )
        .await
        .unwrap();
    fixture.create("gone", "gone@example.test").await.unwrap();
    fixture.remove("gone", &at_version(1)).await;
    let before = fixture.kept().await;
    let (on, ada) = (EmailAdmission::On, "ada@example.test");
    let create = async |actor: &ChangeContext, request: &RequestId, admission| {
        fixture.create_as(actor, request, ada, admission, "x").await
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
            create(actor, &request, on).await,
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
            create(owner, &request, EmailAdmission::Off).await,
            "EmailAdmissionOff",
        ),
        (create(owner, &replayed, on).await, "RequestAlreadyApplied"),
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
        let created = fixture.create_as(owner, &request, text, on, "x").await;
        let changed = fixture.change("first", &at_version(1), text).await;
        for outcome in [created, changed] {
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
    let created = fixture.create("ada", "ada@example.test").await.unwrap();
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
    crate::tests::set_upstream_disabled(&database, &user("ada"), true).await;

    let changed = fixture
        .change("ada", &at_version(2), " Ada@New.test ")
        .await
        .unwrap();

    assert_eq!(
        changed.version(),
        created.version().next().unwrap().next().unwrap()
    );
    assert!(changed.upstream_disabled());
    assert!(!changed.enabled());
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
    fixture.create("bea", "ada@example.test").await.unwrap();
}

// Catches: `can_change_email`, `email_changes`, or `profile_name_changes`
// allowing edits outside Built-in Sign-in or refusing `InviteMode::CredentialLink`.
#[test]
fn invite_mode_allows_changing_email_only_with_credential_link() {
    for (mode, allowed, email_policy, name_policy) in [
        (
            InviteMode::None,
            false,
            EmailChanges::Off,
            crate::ProfileNameChanges::Off,
        ),
        (
            InviteMode::CredentialLink,
            true,
            EmailChanges::On,
            crate::ProfileNameChanges::On,
        ),
        (
            InviteMode::IdentityProvider,
            false,
            EmailChanges::Off,
            crate::ProfileNameChanges::Off,
        ),
    ] {
        assert_eq!(mode.can_change_email(), allowed, "{mode:?}");
        assert_eq!(mode.email_changes(), email_policy, "{mode:?}");
        assert_eq!(mode.profile_name_changes(), name_policy, "{mode:?}");
    }
}

// Catches: `FirstOwnerProfile::parse` accepting invalid emails or names, or
// counting UTF-8 bytes instead of Unicode scalar values (`ProfileName`).
#[test]
fn first_owner_profile_refuses_invalid_emails_and_names() {
    let at_limit = "é".repeat(crate::MAX_PROFILE_NAME_CHARS);
    let over_limit = "é".repeat(crate::MAX_PROFILE_NAME_CHARS + 1);
    for (email, name) in [
        ("not-an-email", "Ada"),
        ("ada@example.test", "   "),
        ("ada@example.test", "Ada\nLovelace"),
        ("ada@example.test", &over_limit),
    ] {
        assert!(matches!(
            FirstOwnerProfile::parse(email, name),
            Err(Error::InvalidInput(_))
        ));
    }
    let parsed = FirstOwnerProfile::parse("  Ada@Example.test ", "  Ada Lovelace  ").unwrap();
    assert_eq!(parsed.name(), "Ada Lovelace");
    assert_eq!(
        FirstOwnerProfile::parse("ada@example.test", &at_limit)
            .unwrap()
            .name(),
        at_limit
    );
}

async fn try_first_owner(
    db: &std::sync::Arc<coral_db::Database>,
    id: &str,
    email: &str,
    name: &str,
) -> Outcome {
    let organization = OrganizationModule::new(db.clone());
    let input =
        crate::FirstOwnerClaimInput::parse(email, name, organization.directory_provisioning())?;
    let mut tx = db.begin().await.unwrap();
    let claim = organization
        .resolve_first_owner_claim_in_transaction(
            &mut tx,
            &user(id),
            &input,
            UnixNanos::new(42),
            trace('a'),
        )
        .await?;
    let crate::FirstOwnerClaim::Created(created) = claim else {
        panic!("expected Created, got {claim:?}");
    };
    tx.commit().await.unwrap();
    Ok(created)
}

type OrgSnapshot = (
    Vec<(String, String, i64, i64)>,
    Vec<(String, Option<String>, Option<String>, Option<i64>, i64)>,
    Vec<(String, String, String, i64, String)>,
);

async fn org_snapshot(db: &coral_db::Database) -> OrgSnapshot {
    let sel = |table: &str, cols: &[&str], order: &str| {
        Query::select()
            .columns(cols.iter().copied().map(Alias::new))
            .from(Alias::new(table))
            .order_by(Alias::new(order), sea_query::Order::Asc)
            .to_owned()
    };
    (
        db.fetch_all(sel(
            "organization_authority_records",
            &["user_id", "role", "upstream_disabled", "removed"],
            "user_id",
        ))
        .await
        .unwrap(),
        db.fetch_all(sel(
            "user_profiles",
            &["user_id", "name", "email", "email_verified", "observed_at"],
            "user_id",
        ))
        .await
        .unwrap(),
        db.fetch_all(sel(
            "organization_lifecycle_events",
            &[
                "actor_user_id",
                "target_user_id",
                "action",
                "occurred_at_unix_nanos",
                "trace_id",
            ],
            "target_user_id",
        ))
        .await
        .unwrap(),
    )
}

fn expected_after_first_owner(
    mut before: OrgSnapshot,
    winner: &UserId,
    name: &str,
    email: &str,
    trace: &TraceId,
) -> OrgSnapshot {
    let id = winner.as_str().to_owned();
    before.0.push((id.clone(), "owner".into(), 0, 0));
    before.0.sort();
    before
        .1
        .push((id.clone(), Some(name.into()), Some(email.into()), None, 0));
    before.1.sort();
    before.2.push((
        id.clone(),
        id,
        Action::Created.as_str().into(),
        42,
        trace.as_str().to_owned(),
    ));
    before.2.sort_by(|a, b| a.1.cmp(&b.1));
    before
}

// Catches: `resolve_first_owner_claim_in_transaction` accepting a held email, leaving
// the wrong role/profile/event, failing to refuse once an enabled or
// upstream-suspended Owner exists, writing on refusal, or committing two Owners.
#[tokio::test(flavor = "multi_thread")]
async fn creating_the_first_owner_commits_once_and_refuses_once_an_owner_exists() {
    let database = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let db = database.database();
    let organization = OrganizationModule::new(db.clone());
    let trace = trace('a');
    assert!(!organization.has_owner().await.unwrap());

    organization
        .provision_login(&context("member", OrganizationRole::Member))
        .await
        .unwrap();
    let mut tx = db.begin().await.unwrap();
    OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
        .await
        .unwrap();
    let mp = crate::VerifiedUserProfile::new(Some("M"), Some("member@example.test"), None, None);
    OrganizationModule::refresh_profile_in_transaction(
        &mut tx,
        &user("member"),
        mp,
        UnixNanos::new(10),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let before_race = org_snapshot(&db).await;

    let held = try_first_owner(&db, "owner-held", " MEMBER@example.test ", "Ada").await;
    assert!(matches!(&held, Err(Error::EmailHeld(h)) if h == &user("member")));
    assert_eq!(org_snapshot(&db).await, before_race);

    let (first, second) = tokio::join!(
        try_first_owner(&db, "owner-a", "  Ada@Example.test ", "  Ada Lovelace  "),
        try_first_owner(&db, "owner-b", "bea@example.test", "Bea"),
    );
    let (created, refused, winner_name, winner_email) = match (first, second) {
        (Ok(created), Err(refused)) => (created, refused, "Ada Lovelace", "Ada@Example.test"),
        (Err(refused), Ok(created)) => (created, refused, "Bea", "bea@example.test"),
        other => panic!("one commits and the other is refused: {other:?}"),
    };
    assert!(matches!(refused, Error::OrganizationOwnerAlreadyExists));
    assert_eq!(
        (created.role(), created.enabled(), created.version().get()),
        (OrganizationRole::Owner, true, 1)
    );
    assert!(organization.has_owner().await.unwrap());
    assert_eq!(
        org_snapshot(&db).await,
        expected_after_first_owner(
            before_race,
            created.user_id(),
            winner_name,
            winner_email,
            &trace
        )
    );
    let actor = organization
        .resolve_user_authority(created.user_id())
        .await
        .unwrap();
    let (_, profile) = organization
        .inspect_current_membership(&actor)
        .await
        .unwrap();
    assert_eq!(
        (profile.name.as_deref(), profile.email.as_deref()),
        (Some(winner_name), Some(winner_email))
    );
    assert!(
        organization
            .list_lifecycle_events(&actor)
            .await
            .unwrap()
            .iter()
            .any(|e| &e.actor_user_id == created.user_id()
                && &e.target_user_id == created.user_id()
                && e.action == Action::Created
                && e.occurred_at == UnixNanos::new(42)
                && e.trace_id == trace)
    );

    // An upstream-suspended Owner still counts as a current Owner and writes nothing on refusal.
    let mut tx = db.begin().await.unwrap();
    OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
        .await
        .unwrap();
    OrganizationModule::set_upstream_disabled_in_transaction(
        &mut tx,
        created.user_id(),
        true,
        UnixNanos::new(50),
        &trace,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let before_refusal = org_snapshot(&db).await;
    assert!(organization.has_owner().await.unwrap());
    assert!(matches!(
        try_first_owner(&db, "owner-c", "carol@example.test", "Carol").await,
        Err(Error::OrganizationOwnerAlreadyExists)
    ));
    assert_eq!(org_snapshot(&db).await, before_refusal);
}

async fn seed_directory_member_for_claim(
    db: &std::sync::Arc<coral_db::Database>,
    user_id: &UserId,
    display_name: &str,
    email: &str,
    disabled: bool,
) {
    let organization = OrganizationModule::new(db.clone());
    organization
        .provision_login(&context(user_id.as_str(), OrganizationRole::Member))
        .await
        .unwrap();
    let profile = crate::DirectoryUserProfile::parse(
        Some(display_name),
        Some("Ada"),
        Some("Lovelace"),
        Some(email),
    )
    .unwrap();
    let mut tx = db.begin().await.unwrap();
    OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
        .await
        .unwrap();
    OrganizationModule::write_directory_profile_in_transaction(&mut tx, user_id, &profile)
        .await
        .unwrap();
    if disabled {
        OrganizationModule::set_upstream_disabled_in_transaction(
            &mut tx,
            user_id,
            true,
            UnixNanos::new(20),
            &trace('e'),
        )
        .await
        .unwrap();
    }
    tx.execute(
        Query::insert()
            .into_table(Alias::new("user_identifiers"))
            .columns(
                [
                    "kind",
                    "value",
                    "user_id",
                    "linked_at_unix_nanos",
                    "lowercase_value",
                ]
                .map(Alias::new),
            )
            .values_panic([
                "directory_user_name".into(),
                email.into(),
                user_id.as_str().into(),
                1_i64.into(),
                Some(email.to_ascii_lowercase()).into(),
            ])
            .to_owned(),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
}

async fn seed_local_member_for_claim(
    db: &std::sync::Arc<coral_db::Database>,
    user_id: &UserId,
    name: &str,
    email: &str,
) {
    OrganizationModule::new(db.clone())
        .provision_login(&context(user_id.as_str(), OrganizationRole::Member))
        .await
        .unwrap();
    let mut tx = db.begin().await.unwrap();
    OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
        .await
        .unwrap();
    OrganizationModule::refresh_profile_in_transaction(
        &mut tx,
        user_id,
        crate::VerifiedUserProfile::new(Some(name), Some(email), None, None),
        UnixNanos::new(10),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
}

#[derive(Debug)]
enum ClaimResult {
    Created(crate::OrganizationMembership),
    Promoted(crate::OrganizationMembership),
}

async fn try_claim_first_owner(
    db: &coral_db::Database,
    module: &OrganizationModule,
    candidate: &str,
    email: &str,
    name: &str,
    trace_ch: char,
) -> Result<ClaimResult, Error> {
    let input = crate::FirstOwnerClaimInput::parse(email, name, module.directory_provisioning())?;
    let mut tx = db.begin().await.unwrap();
    let resolved = module
        .resolve_first_owner_claim_in_transaction(
            &mut tx,
            &user(candidate),
            &input,
            UnixNanos::new(42),
            trace(trace_ch),
        )
        .await;
    let outcome = match resolved {
        Ok(crate::FirstOwnerClaim::Created(created)) => Ok(ClaimResult::Created(created)),
        Ok(crate::FirstOwnerClaim::DirectoryMember(membership)) => {
            OrganizationModule::promote_first_owner_in_transaction(
                &mut tx,
                &membership,
                UnixNanos::new(42),
                trace(trace_ch),
            )
            .await
            .map(ClaimResult::Promoted)
        }
        Err(err) => Err(err),
    };
    if outcome.is_ok() {
        tx.commit().await.unwrap();
    } else {
        tx.rollback().await.unwrap();
    }
    outcome
}

// Catches: `resolve_first_owner_claim_in_transaction` /
// `promote_first_owner_in_transaction` failing to promote an enabled
// Directory-managed Member (or overwriting their Directory profile), failing
// to refuse a disabled Directory Member, non-Directory Member, or unconfigured
// provisioning, or accepting blank names when creating a brand-new Owner.
#[tokio::test]
async fn claiming_first_owner_promotes_enabled_directory_member_and_refuses_ineligible_holders() {
    let database = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let db = database.database();
    let unconfigured = OrganizationModule::new(db.clone());
    let configured = OrganizationModule::new(db.clone())
        .with_directory_provisioning(crate::DirectoryProvisioning::Configured);

    let dir_enabled = user("dir-enabled");
    seed_directory_member_for_claim(&db, &dir_enabled, "Ada Lovelace", "Ada@Corp.test", false)
        .await;
    seed_directory_member_for_claim(
        &db,
        &user("dir-disabled"),
        "Suspended User",
        "off@corp.test",
        true,
    )
    .await;
    seed_local_member_for_claim(&db, &user("local-member"), "Local", "local@corp.test").await;
    let baseline = org_snapshot(&db).await;

    let refusal_cases: [(&str, &OrganizationModule, &str, &str); 4] = [
        ("unconfigured", &unconfigured, "ada@corp.test", "Ada"),
        ("disabled", &configured, "OFF@corp.test", ""),
        ("local", &configured, "local@corp.test", ""),
        ("blank-name", &configured, "new@corp.test", "   "),
    ];
    for (label, module, email, name) in refusal_cases {
        let err = try_claim_first_owner(&db, module, "candidate", email, name, 'c')
            .await
            .unwrap_err();
        match label {
            "unconfigured" => assert!(matches!(err, Error::EmailHeld(h) if h == dir_enabled)),
            "disabled" => assert!(matches!(err, Error::MemberTargetNotEnabled)),
            "local" => assert!(matches!(err, Error::EmailHeld(h) if h == user("local-member"))),
            "blank-name" => assert!(matches!(err, Error::InvalidInput(_))),
            _ => unreachable!(),
        }
        assert_eq!(org_snapshot(&db).await, baseline, "{label}");
    }

    let outcome = try_claim_first_owner(
        &db,
        &configured,
        "unused-new-id",
        "  ADA@corp.test ",
        "",
        'f',
    )
    .await
    .unwrap();
    let ClaimResult::Promoted(promoted) = outcome else {
        panic!("expected Promoted, got {outcome:?}");
    };
    assert_eq!(promoted.user_id(), &dir_enabled);
    assert_eq!(
        (
            promoted.role(),
            promoted.enabled(),
            promoted.version().get()
        ),
        (OrganizationRole::Owner, true, 2)
    );
    let actor = configured
        .resolve_user_authority(&dir_enabled)
        .await
        .unwrap();
    let (_, profile) = configured.inspect_current_membership(&actor).await.unwrap();
    assert_eq!(
        (
            profile.name.as_deref(),
            profile.given_name.as_deref(),
            profile.family_name.as_deref(),
            profile.email.as_deref(),
        ),
        (
            Some("Ada Lovelace"),
            Some("Ada"),
            Some("Lovelace"),
            Some("Ada@Corp.test")
        )
    );
    assert!(
        configured
            .list_lifecycle_events(&actor)
            .await
            .unwrap()
            .iter()
            .any(|event| event.actor_user_id == dir_enabled
                && event.target_user_id == dir_enabled
                && event.action == Action::RoleUpdated
                && event.occurred_at == UnixNanos::new(42)
                && event.trace_id == trace('f'))
    );
}

// Catches: `DirectoryProvisioning::Configured` breaking brand-new Owner
// creation when no current Member holds the email and a valid name is supplied.
#[tokio::test]
async fn claiming_first_owner_creates_new_owner_when_configured_and_email_unheld() {
    let database = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let db = database.database();
    let configured = OrganizationModule::new(db.clone())
        .with_directory_provisioning(crate::DirectoryProvisioning::Configured);
    seed_directory_member_for_claim(
        &db,
        &user("other-member"),
        "Other User",
        "other@corp.test",
        false,
    )
    .await;

    let outcome = try_claim_first_owner(
        &db,
        &configured,
        "brand-new-owner",
        "  Grace@Corp.test ",
        "  Grace Hopper ",
        '9',
    )
    .await
    .unwrap();
    let ClaimResult::Created(created) = outcome else {
        panic!("expected Created, got {outcome:?}");
    };
    assert_eq!(created.user_id(), &user("brand-new-owner"));
    assert_eq!(
        (created.role(), created.enabled(), created.version().get()),
        (OrganizationRole::Owner, true, 1)
    );
    let actor = configured
        .resolve_user_authority(created.user_id())
        .await
        .unwrap();
    let (_, profile) = configured.inspect_current_membership(&actor).await.unwrap();
    assert_eq!(
        (profile.name.as_deref(), profile.email.as_deref()),
        (Some("Grace Hopper"), Some("Grace@Corp.test"))
    );
    assert!(
        configured
            .list_lifecycle_events(&actor)
            .await
            .unwrap()
            .iter()
            .any(|event| event.actor_user_id == user("brand-new-owner")
                && event.target_user_id == user("brand-new-owner")
                && event.action == Action::Created
                && event.occurred_at == UnixNanos::new(42)
                && event.trace_id == trace('9'))
    );
}
