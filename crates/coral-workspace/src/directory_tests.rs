//! Structured Directory profiles, Directory profile locks, and Directory
//! lifecycle events in `coral-workspace`.

use std::collections::HashSet;

use coral_db::UnixNanos;
use coral_test_support::TestDatabase;
use sea_query::{Alias, OnConflict, Query};

use crate::tests::{
    at_version, list_organization_memberships as list_memberships,
    set_upstream_disabled_at as set_upstream,
};
use crate::{
    AccessRemovalTarget, AuthenticatedUser, ChangeContext, Denial, DirectoryProvisioning,
    DirectoryUserChange, DirectoryUserProfile, EmailChanges, Error, IfMatch, LifecycleOutcome,
    MAX_PROFILE_NAME_CHARS, OrganizationLifecycleAction, OrganizationModule, OrganizationRole,
    ProfileNameChanges, TraceId, UserId, UserProfile, VerifiedUserProfile, WorkspaceModule,
};

fn user(id: &str) -> UserId {
    UserId::parse(id).unwrap()
}

fn context(id: &str, role: OrganizationRole) -> ChangeContext {
    ChangeContext::new(
        AuthenticatedUser::organization_member(user(id), role),
        UnixNanos::new(10),
        TraceId::parse(&"d".repeat(32)).unwrap(),
    )
}

async fn write_directory_profile(
    db: &coral_db::Database,
    user_id: &UserId,
    profile: &DirectoryUserProfile,
) -> Result<UserProfile, Error> {
    let mut tx = db.begin().await.unwrap();
    OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
        .await
        .unwrap();
    let result =
        OrganizationModule::write_directory_profile_in_transaction(&mut tx, user_id, profile).await;
    if result.is_ok() {
        tx.commit().await.unwrap();
    }
    result
}

async fn link_identifier(db: &coral_db::Database, user_id: &UserId, kind: &str, value: &str) {
    let mut tx = db.begin().await.unwrap();
    let lowercase = (kind == "directory_user_name").then(|| value.to_lowercase());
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
                kind.into(),
                value.into(),
                user_id.as_str().into(),
                1_i64.into(),
                lowercase.into(),
            ])
            .on_conflict(OnConflict::new().do_nothing().to_owned())
            .to_owned(),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
}

async fn remove_member_with_provisioning(
    db: &coral_db::Database,
    workspaces: &WorkspaceModule,
    actor: &ChangeContext,
    target: &UserId,
    if_match: &IfMatch,
    provisioning: DirectoryProvisioning,
) -> Result<(), Error> {
    let mut tx = db.begin().await.unwrap();
    let prepared = workspaces
        .prepare_access_removal_with_provisioning_in_transaction(
            &mut tx,
            actor,
            AccessRemovalTarget::OrganizationMember {
                user: target,
                if_match,
                transfer_to: None,
            },
            provisioning,
        )
        .await?;
    workspaces
        .apply_access_removal_in_transaction(&mut tx, actor, prepared)
        .await?;
    tx.commit().await.unwrap();
    Ok(())
}

// Catches: control characters, overlong structured names, or malformed primary
// emails slipping past DirectoryUserProfile::parse.
#[test]
fn directory_user_profile_validation_rejects_control_chars_overlong_names_and_bad_emails() {
    let overlong = "a".repeat(MAX_PROFILE_NAME_CHARS + 1);
    let max_unicode = "é".repeat(MAX_PROFILE_NAME_CHARS);
    let valid = DirectoryUserProfile::parse(
        Some(&max_unicode),
        Some(&max_unicode),
        Some(&max_unicode),
        Some("unicode@example.test"),
    )
    .unwrap();
    assert_eq!(valid.name(), Some(max_unicode.as_str()));

    // A derived `"given_name family_name"` longer than MAX_PROFILE_NAME_CHARS
    // round-trips cleanly when echoed back as `display_name`, while any
    // non-derived overlong `display_name` is still rejected.
    let long_given = "A".repeat(200);
    let long_family = "B".repeat(200);
    let derived = DirectoryUserProfile::parse(
        None,
        Some(&long_given),
        Some(&long_family),
        Some("long@example.test"),
    )
    .unwrap();
    let expected_derived = format!("{long_given} {long_family}");
    assert_eq!(derived.name(), Some(expected_derived.as_str()));
    let round_tripped = DirectoryUserProfile::parse(
        derived.name(),
        derived.given_name(),
        derived.family_name(),
        derived.email(),
    )
    .unwrap();
    assert_eq!(round_tripped.name(), Some(expected_derived.as_str()));
    let non_derived_overlong = format!("{long_given}-{long_family}");
    assert!(matches!(
        DirectoryUserProfile::parse(
            Some(&non_derived_overlong),
            Some(&long_given),
            Some(&long_family),
            Some("long@example.test"),
        ),
        Err(Error::InvalidInput(_))
    ));

    for (display, given, family, email) in [
        (Some("Ada\nByron"), None, None, None),
        (Some("\n"), None, None, None),
        (Some("Ada\0"), None, None, None),
        (Some(overlong.as_str()), None, None, None),
        (None, Some("Ada\t"), None, None),
        (None, Some(overlong.as_str()), None, None),
        (None, None, Some("Lovelace\r"), None),
        (None, None, Some(overlong.as_str()), None),
        (None, None, None, Some("")),
        (None, None, None, Some("   ")),
        (None, None, None, Some("not-an-email")),
        (None, None, None, Some("a@b@c")),
        (None, None, None, Some("ada@example.test\n")),
    ] {
        assert!(
            matches!(
                DirectoryUserProfile::parse(display, given, family, email),
                Err(Error::InvalidInput(_))
            ),
            "{display:?} {given:?} {family:?} {email:?}"
        );
    }
}

struct ProfileCase {
    id: &'static str,
    input: (
        Option<&'static str>,
        Option<&'static str>,
        Option<&'static str>,
        Option<&'static str>,
    ),
    expected: (
        Option<&'static str>,
        Option<&'static str>,
        Option<&'static str>,
        Option<&'static str>,
    ),
}

const PROFILE_CASES: [ProfileCase; 7] = [
    ProfileCase {
        id: "dir-explicit",
        input: (
            Some("  Dr. Ada  "),
            Some("  Ada "),
            Some(" Lovelace "),
            Some("  Ada@Example.Test "),
        ),
        expected: (
            Some("Dr. Ada"),
            Some("Ada"),
            Some("Lovelace"),
            Some("Ada@Example.Test"),
        ),
    },
    ProfileCase {
        id: "dir-joined",
        input: (
            None,
            Some("  Grace "),
            Some(" Hopper  "),
            Some("grace@example.test"),
        ),
        expected: (
            Some("Grace Hopper"),
            Some("Grace"),
            Some("Hopper"),
            Some("grace@example.test"),
        ),
    },
    ProfileCase {
        id: "dir-blank-display",
        input: (
            Some("   "),
            Some("Alan"),
            Some("Turing"),
            Some("alan@example.test"),
        ),
        expected: (
            Some("Alan Turing"),
            Some("Alan"),
            Some("Turing"),
            Some("alan@example.test"),
        ),
    },
    ProfileCase {
        id: "dir-given-only",
        input: (None, Some("Cher"), None, Some("cher@example.test")),
        expected: (Some("Cher"), Some("Cher"), None, Some("cher@example.test")),
    },
    ProfileCase {
        id: "dir-family-only",
        input: (None, None, Some("Babbage"), Some("babbage@example.test")),
        expected: (
            Some("Babbage"),
            None,
            Some("Babbage"),
            Some("babbage@example.test"),
        ),
    },
    ProfileCase {
        id: "dir-no-names",
        input: (None, Some(" "), Some(""), Some("anon@example.test")),
        expected: (None, None, None, Some("anon@example.test")),
    },
    ProfileCase {
        id: "dir-empty-all",
        input: (None, None, None, None),
        expected: (None, None, None, None),
    },
];

async fn assert_directory_profile_case(
    db: &coral_db::Database,
    org: &OrganizationModule,
    case: &ProfileCase,
) {
    let member = context(case.id, OrganizationRole::Member);
    org.provision_login(&member).await.unwrap();
    let parsed =
        DirectoryUserProfile::parse(case.input.0, case.input.1, case.input.2, case.input.3)
            .unwrap();
    assert_eq!(
        (
            parsed.name(),
            parsed.given_name(),
            parsed.family_name(),
            parsed.email()
        ),
        case.expected,
        "{}",
        case.id
    );

    let mut tx = db.begin().await.unwrap();
    OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
        .await
        .unwrap();
    OrganizationModule::refresh_profile_in_transaction(
        &mut tx,
        member.actor().user_id(),
        VerifiedUserProfile::new(
            Some("Stale Login"),
            Some(&format!("stale-{}@example.test", case.id)),
            Some(false),
            Some("old.example"),
        ),
        UnixNanos::new(999_999),
    )
    .await
    .unwrap();
    let written = OrganizationModule::write_directory_profile_in_transaction(
        &mut tx,
        member.actor().user_id(),
        &parsed,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    let (_, inspected) = org
        .inspect_current_membership(member.actor())
        .await
        .unwrap();
    assert_eq!(inspected, written, "{}", case.id);
    assert_eq!(
        (
            written.name.as_deref(),
            written.given_name.as_deref(),
            written.family_name.as_deref(),
            written.email.as_deref(),
        ),
        case.expected,
        "{}",
        case.id
    );
    if let Some(expected_email) = case.expected.3 {
        let mut tx = db.begin_read_snapshot().await.unwrap();
        let rows =
            OrganizationModule::current_members_by_email_in_transaction(&mut tx, expected_email)
                .await
                .unwrap();
        tx.commit().await.unwrap();
        assert_eq!(
            rows,
            vec![(member.actor().user_id().clone(), Some(true))],
            "Directory primary email must be verified: {}",
            case.id
        );
    }
}

// Catches: structured given/family names being dropped, wrong display-name
// fallback, unverified Directory primary email, or stale observed_at blocking a
// Directory write.
#[tokio::test]
async fn directory_profile_persists_structured_names_derives_display_name_and_verifies_email() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let db = fixture.database();
    let org = OrganizationModule::new(db.clone());
    let owner = context("dir-prof-owner", OrganizationRole::Owner);
    org.provision_login(&owner).await.unwrap();

    for case in &PROFILE_CASES {
        assert_directory_profile_case(&db, &org, case).await;
    }

    let listed = list_memberships(&org, owner.actor()).await.unwrap();
    let (_, explicit_profile) = listed
        .iter()
        .find(|(m, _)| m.user_id().as_str() == "dir-explicit")
        .unwrap();
    assert_eq!(
        (
            explicit_profile.name.as_deref(),
            explicit_profile.given_name.as_deref(),
            explicit_profile.family_name.as_deref(),
        ),
        (Some("Dr. Ada"), Some("Ada"), Some("Lovelace"))
    );

    let cleared = DirectoryUserProfile::parse(Some("Ada"), None, None, None).unwrap();
    let cleared_profile = write_directory_profile(&db, &user("dir-explicit"), &cleared)
        .await
        .unwrap();
    assert_eq!(
        (
            cleared_profile.name.as_deref(),
            cleared_profile.given_name,
            cleared_profile.family_name,
            cleared_profile.email,
        ),
        (Some("Ada"), None, None, None)
    );
}

// Catches: Directory profile writes allowing primary-email collisions with
// enabled or suspended current Members, rejecting same-User recasing, or
// letting removed Members block reuse.
#[tokio::test]
async fn directory_profile_enforces_primary_email_uniqueness_across_current_members() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let db = fixture.database();
    let org = OrganizationModule::new(db.clone());
    let owner = context("uniq-owner", OrganizationRole::Owner);
    let enabled = context("uniq-enabled", OrganizationRole::Member);
    let suspended = context("uniq-suspended", OrganizationRole::Member);
    let challenger = context("uniq-challenger", OrganizationRole::Member);
    for actor in [&owner, &enabled, &suspended, &challenger] {
        org.provision_login(actor).await.unwrap();
    }
    let enabled_profile =
        DirectoryUserProfile::parse(Some("Ada"), None, None, Some("Ada@Example.Test")).unwrap();
    write_directory_profile(&db, enabled.actor().user_id(), &enabled_profile)
        .await
        .unwrap();
    let suspended_profile =
        DirectoryUserProfile::parse(Some("Susp"), None, None, Some("suspended@example.test"))
            .unwrap();
    write_directory_profile(&db, suspended.actor().user_id(), &suspended_profile)
        .await
        .unwrap();
    set_upstream(&db, suspended.actor().user_id(), true, 20).await;

    for (taken_email, expected_holder) in [
        ("ADA@EXAMPLE.TEST", enabled.actor().user_id()),
        ("SUSPENDED@EXAMPLE.TEST", suspended.actor().user_id()),
    ] {
        let colliding =
            DirectoryUserProfile::parse(Some("Other"), None, None, Some(taken_email)).unwrap();
        let err = write_directory_profile(&db, challenger.actor().user_id(), &colliding)
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::EmailHeld(ref holder) if holder == expected_holder),
            "{taken_email}: {err:?}"
        );
    }

    // Same user can re-case their own email.
    let recased =
        DirectoryUserProfile::parse(Some("Ada"), None, None, Some("ada@example.test")).unwrap();
    let updated = write_directory_profile(&db, enabled.actor().user_id(), &recased)
        .await
        .unwrap();
    assert_eq!(updated.email.as_deref(), Some("ada@example.test"));

    // Removed member's email does not block a current member.
    remove_member_with_provisioning(
        &db,
        &WorkspaceModule::new(db.clone()),
        &owner,
        suspended.actor().user_id(),
        &IfMatch::any(),
        DirectoryProvisioning::Unconfigured,
    )
    .await
    .unwrap();
    let reclaimed = DirectoryUserProfile::parse(
        Some("Reclaimed"),
        None,
        None,
        Some("suspended@example.test"),
    )
    .unwrap();
    let reclaimed_profile = write_directory_profile(&db, challenger.actor().user_id(), &reclaimed)
        .await
        .unwrap();
    assert_eq!(
        reclaimed_profile.email.as_deref(),
        Some("suspended@example.test")
    );
}

async fn refresh_profile(
    db: &coral_db::Database,
    user_id: &UserId,
    name: &str,
    email: &str,
    observed_at: i64,
    provisioning: DirectoryProvisioning,
) {
    let mut tx = db.begin().await.unwrap();
    OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
        .await
        .unwrap();
    OrganizationModule::refresh_profile_for_provisioning_in_transaction(
        &mut tx,
        user_id,
        VerifiedUserProfile::new(Some(name), Some(email), Some(true), Some("idp.example")),
        UnixNanos::new(observed_at),
        provisioning,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
}

// Catches: sign-in profile refresh overwriting a Directory-managed User while
// DirectoryProvisioning::Configured, skipping non-managed or sign-in-only
// Users, or failing to restore ordinary refresh when switched off.
#[tokio::test]
async fn sign_in_profile_refresh_leaves_directory_managed_users_unchanged_only_while_configured() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let db = fixture.database();
    let configured = OrganizationModule::new(db.clone())
        .with_directory_provisioning(DirectoryProvisioning::Configured);
    let unconfigured = OrganizationModule::new(db.clone());
    assert_eq!(
        DirectoryProvisioning::default(),
        DirectoryProvisioning::Unconfigured
    );
    assert_eq!(
        unconfigured.directory_provisioning(),
        DirectoryProvisioning::Unconfigured
    );
    assert_eq!(
        configured.directory_provisioning(),
        DirectoryProvisioning::Configured
    );

    let cases = [
        ("u-dir-uname", &["directory_user_name"][..], true),
        ("u-dir-ext", &["directory_external_id"][..], true),
        (
            "u-dir-both",
            &["directory_user_name", "directory_external_id"][..],
            true,
        ),
        ("u-sub-only", &["subject"][..], false),
        ("u-nid-only", &["name_id"][..], false),
        ("u-plain", &[][..], false),
    ];

    for (id, kinds, managed) in cases {
        let member = context(id, OrganizationRole::Member);
        configured.provision_login(&member).await.unwrap();
        for kind in kinds {
            link_identifier(&db, member.actor().user_id(), kind, &format!("{kind}:{id}")).await;
        }
        let initial = DirectoryUserProfile::parse(
            Some("Directory Name"),
            Some("Directory"),
            Some("Name"),
            Some(&format!("{id}@dir.example.test")),
        )
        .unwrap();
        let seeded = write_directory_profile(&db, member.actor().user_id(), &initial)
            .await
            .unwrap();

        refresh_profile(
            &db,
            member.actor().user_id(),
            "IdP Name",
            &format!("{id}@idp.example.test"),
            500,
            configured.directory_provisioning(),
        )
        .await;

        let (_, after_configured) = configured
            .inspect_current_membership(member.actor())
            .await
            .unwrap();
        if managed {
            assert_eq!(after_configured, seeded, "managed {id} must not overwrite");
            refresh_profile(
                &db,
                member.actor().user_id(),
                "After Switch Off",
                &format!("{id}@switchoff.example.test"),
                600,
                DirectoryProvisioning::Unconfigured,
            )
            .await;
            let (_, after_off) = unconfigured
                .inspect_current_membership(member.actor())
                .await
                .unwrap();
            assert_eq!(after_off.name.as_deref(), Some("After Switch Off"), "{id}");
            assert_eq!(after_off.given_name, None, "{id} clears stale given_name");
            assert_eq!(after_off.family_name, None, "{id} clears stale family_name");
            assert_eq!(
                after_off.email.as_deref(),
                Some(format!("{id}@switchoff.example.test").as_str()),
                "{id}"
            );
        } else {
            assert_eq!(after_configured.name.as_deref(), Some("IdP Name"), "{id}");
            assert_eq!(
                after_configured.given_name, None,
                "{id} clears stale given_name"
            );
            assert_eq!(
                after_configured.family_name, None,
                "{id} clears stale family_name"
            );
            assert_eq!(
                after_configured.email.as_deref(),
                Some(format!("{id}@idp.example.test").as_str()),
                "{id}"
            );
        }
    }
}

struct LockFixture {
    _db_guard: TestDatabase,
    configured: OrganizationModule,
    unconfigured: OrganizationModule,
    owner: ChangeContext,
    dir_uname: ChangeContext,
    dir_ext: ChangeContext,
    disabled_dir: ChangeContext,
    removed_dir: ChangeContext,
    invited: ChangeContext,
    sub_only: ChangeContext,
}

impl LockFixture {
    async fn new() -> Self {
        let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
        let db = fixture.database();
        let configured = OrganizationModule::new(db.clone())
            .with_directory_provisioning(DirectoryProvisioning::Configured);
        let unconfigured = OrganizationModule::new(db.clone());
        let owner = context("lock-owner", OrganizationRole::Owner);
        let dir_uname = context("lock-dir-uname", OrganizationRole::Member);
        let dir_ext = context("lock-dir-ext", OrganizationRole::Member);
        let disabled_dir = context("lock-dir-disabled", OrganizationRole::Member);
        let removed_dir = context("lock-dir-removed", OrganizationRole::Member);
        let invited = context("lock-invited", OrganizationRole::Member);
        let sub_only = context("lock-sub-only", OrganizationRole::Member);
        for actor in [
            &owner,
            &dir_uname,
            &dir_ext,
            &disabled_dir,
            &removed_dir,
            &invited,
            &sub_only,
        ] {
            configured.provision_login(actor).await.unwrap();
        }
        link_identifier(
            &db,
            dir_uname.actor().user_id(),
            "directory_user_name",
            "ada@corp",
        )
        .await;
        link_identifier(
            &db,
            dir_ext.actor().user_id(),
            "directory_external_id",
            "ext-1",
        )
        .await;
        link_identifier(
            &db,
            disabled_dir.actor().user_id(),
            "directory_user_name",
            "dis@corp",
        )
        .await;
        link_identifier(
            &db,
            removed_dir.actor().user_id(),
            "directory_user_name",
            "rem@corp",
        )
        .await;
        link_identifier(&db, sub_only.actor().user_id(), "subject", "oidc-sub-1").await;
        for (actor, email) in [
            (&dir_uname, "ada@corp.example.test"),
            (&dir_ext, "grace@corp.example.test"),
            (&disabled_dir, "disabled@corp.example.test"),
            (&invited, "invited@corp.example.test"),
            (&sub_only, "sub@corp.example.test"),
        ] {
            let p = DirectoryUserProfile::parse(Some("Initial"), None, None, Some(email)).unwrap();
            write_directory_profile(&db, actor.actor().user_id(), &p)
                .await
                .unwrap();
        }
        set_upstream(&db, disabled_dir.actor().user_id(), true, 20).await;
        remove_member_with_provisioning(
            &db,
            &WorkspaceModule::new(db.clone()),
            &owner,
            removed_dir.actor().user_id(),
            &IfMatch::any(),
            DirectoryProvisioning::Unconfigured,
        )
        .await
        .unwrap();
        Self {
            _db_guard: fixture,
            configured,
            unconfigured,
            owner,
            dir_uname,
            dir_ext,
            disabled_dir,
            removed_dir,
            invited,
            sub_only,
        }
    }
}

// Catches: local `change_email` or `set_own_profile_name` editing a Directory-
// managed User while Configured, leaking Directory status to non-Owners or
// disabled/removed callers, blocking non-managed Users in the same deployment,
// or leaving locks stuck after explicit switch-off.
async fn assert_configured_profile_lock_refusals(f: &LockFixture) {
    for (target, same_email) in [
        (f.dir_uname.actor().user_id(), "ada@corp.example.test"),
        (f.dir_ext.actor().user_id(), "grace@corp.example.test"),
    ] {
        for email in ["changed@corp.example.test", same_email] {
            let err = f
                .configured
                .change_email(&f.owner, target, &at_version(1), email, EmailChanges::On)
                .await
                .unwrap_err();
            assert!(
                matches!(err, Error::ProfileManagedByDirectory),
                "{target} {email}: {err:?}"
            );
        }
    }
    assert!(matches!(
        f.configured
            .change_email(
                &f.invited,
                f.dir_uname.actor().user_id(),
                &at_version(1),
                "x@example.test",
                EmailChanges::On,
            )
            .await,
        Err(Error::PermissionDenied(Denial::OrganizationOwnerRequired))
    ));
    assert!(matches!(
        f.configured
            .change_email(
                &f.owner,
                f.dir_uname.actor().user_id(),
                &at_version(99),
                "x@example.test",
                EmailChanges::On,
            )
            .await,
        Err(Error::OrganizationAuthorityConflict)
    ));
    assert!(matches!(
        f.configured
            .change_email(
                &f.owner,
                f.removed_dir.actor().user_id(),
                &at_version(2),
                "x@example.test",
                EmailChanges::On,
            )
            .await,
        Err(Error::OrganizationMembershipNotFound)
    ));
    for actor in [f.dir_uname.actor(), f.dir_ext.actor()] {
        let err = f
            .configured
            .set_own_profile_name(actor, "Local Edit", ProfileNameChanges::On)
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::ProfileManagedByDirectory),
            "{actor:?}: {err:?}"
        );
    }
    assert!(matches!(
        f.configured
            .set_own_profile_name(f.disabled_dir.actor(), "Local Edit", ProfileNameChanges::On)
            .await,
        Err(Error::PermissionDenied(
            Denial::OrganizationMembershipRequired
        ))
    ));
}

#[tokio::test]
async fn local_email_and_name_edits_lock_only_directory_managed_users_while_configured() {
    let f = LockFixture::new().await;
    let memberships_before = list_memberships(&f.configured, f.owner.actor())
        .await
        .unwrap();
    let events_before = f
        .configured
        .list_lifecycle_events(f.owner.actor())
        .await
        .unwrap()
        .len();

    assert_configured_profile_lock_refusals(&f).await;
    assert_eq!(
        list_memberships(&f.configured, f.owner.actor())
            .await
            .unwrap(),
        memberships_before
    );
    assert_eq!(
        f.configured
            .list_lifecycle_events(f.owner.actor())
            .await
            .unwrap()
            .len(),
        events_before
    );

    // Non-managed Users remain editable while Configured.
    for (target, new_email) in [
        (f.owner.actor().user_id(), "owner-new@corp.example.test"),
        (f.invited.actor().user_id(), "invited-new@corp.example.test"),
        (f.sub_only.actor().user_id(), "sub-new@corp.example.test"),
    ] {
        let (m, p) = f
            .configured
            .change_email(
                &f.owner,
                target,
                &at_version(1),
                new_email,
                EmailChanges::On,
            )
            .await
            .unwrap();
        assert_eq!(
            (m.version().get(), p.email.as_deref()),
            (2, Some(new_email))
        );
    }
    for actor in [f.owner.actor(), f.invited.actor(), f.sub_only.actor()] {
        let (_, p) = f
            .configured
            .set_own_profile_name(actor, "Self Edited", ProfileNameChanges::On)
            .await
            .unwrap();
        assert_eq!(p.name.as_deref(), Some("Self Edited"));
    }

    // Explicit switch-off restores edits for Users who still hold retained Directory identifiers.
    let (m, p) = f
        .unconfigured
        .change_email(
            &f.owner,
            f.dir_uname.actor().user_id(),
            &at_version(1),
            "ada-after-off@corp.example.test",
            EmailChanges::On,
        )
        .await
        .unwrap();
    assert_eq!(
        (m.version().get(), p.email.as_deref()),
        (2, Some("ada-after-off@corp.example.test"))
    );
    let (_, p) = f
        .unconfigured
        .set_own_profile_name(f.dir_ext.actor(), "Grace After Off", ProfileNameChanges::On)
        .await
        .unwrap();
    assert_eq!(p.name.as_deref(), Some("Grace After Off"));
    assert_eq!((p.given_name, p.family_name), (None, None));
}

// Catches: batch Directory-managed lookup performing N+1 queries, misclassifying
// sign-in identifiers as Directory identifiers, or reporting managed while Unconfigured.
#[tokio::test]
async fn batch_directory_managed_lookup_uses_constant_statements_and_respects_mode() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let db = fixture.database();
    let configured = OrganizationModule::new(db.clone())
        .with_directory_provisioning(DirectoryProvisioning::Configured);
    let unconfigured = OrganizationModule::new(db.clone());

    let mut users = Vec::new();
    let mut expected_managed = HashSet::new();
    for i in 0..24_usize {
        let id = user(&format!("batch-u-{i:02}"));
        configured
            .provision_login(&context(id.as_str(), OrganizationRole::Member))
            .await
            .unwrap();
        match i % 4 {
            0 => {
                link_identifier(&db, &id, "directory_user_name", &format!("u{i}@corp")).await;
                expected_managed.insert(id.clone());
            }
            1 => {
                link_identifier(&db, &id, "directory_external_id", &format!("ext-{i}")).await;
                expected_managed.insert(id.clone());
            }
            2 => link_identifier(&db, &id, "subject", &format!("sub-{i}")).await,
            _ => {}
        }
        users.push(id);
    }

    let measure = async |org: &OrganizationModule, slice: &[UserId]| {
        let refs: Vec<&UserId> = slice.iter().collect();
        let mut tx = db.begin_read_snapshot().await.unwrap();
        let before = fixture.statements_sent();
        let found = org
            .directory_managed_users_in_transaction(&mut tx, &refs)
            .await
            .unwrap();
        let delta = fixture.statements_sent() - before;
        tx.commit().await.unwrap();
        (found, delta)
    };

    let small_slice: Vec<UserId> = users.iter().take(2).cloned().collect();
    let (small, small_stmts) = measure(&configured, &small_slice).await;
    let (large, large_stmts) = measure(&configured, &users).await;
    assert_eq!(small_stmts, large_stmts, "batch read must not N+1");
    assert_eq!(small_stmts, 1, "batch read uses one statement");
    assert_eq!(small, small_slice.into_iter().collect());
    assert_eq!(large, expected_managed);

    let (when_off, off_stmts) = measure(&unconfigured, &users).await;
    assert!(when_off.is_empty());
    assert_eq!(off_stmts, 0, "Unconfigured skips database lookup");
}

// Catches: DirectoryUserChange::parse accepting empty, lowercase, whitespace,
// control-char, or overlong channel, request method, or changed field paths.
#[test]
fn directory_user_change_validation_rejects_invalid_metadata() {
    let long_channel = "c".repeat(65);
    let long_method = "M".repeat(33);
    let long_path = "p".repeat(129);
    for (channel, method, paths) in [
        ("", Some("POST"), &["email"][..]),
        ("   ", Some("POST"), &["email"][..]),
        (" dir ", Some("POST"), &["email"][..]),
        ("dir\n", Some("POST"), &["email"][..]),
        ("dir channel", Some("POST"), &["email"][..]),
        (long_channel.as_str(), Some("POST"), &["email"][..]),
        ("directory", Some(""), &["email"][..]),
        ("directory", Some("post"), &["email"][..]),
        ("directory", Some("POST "), &["email"][..]),
        ("directory", Some("POST\n"), &["email"][..]),
        ("directory", Some("POST /Users"), &["email"][..]),
        ("directory", Some(long_method.as_str()), &["email"][..]),
        ("directory", Some("POST"), &[][..]),
        ("directory", Some("POST"), &[""][..]),
        ("directory", Some("POST"), &["  "][..]),
        ("directory", Some("POST"), &["email\n"][..]),
        ("directory", Some("POST"), &["first name"][..]),
        ("directory", Some("POST"), &[long_path.as_str()][..]),
    ] {
        assert!(
            matches!(
                DirectoryUserChange::parse(channel, method, paths),
                Err(Error::InvalidInput(_))
            ),
            "{channel:?} {method:?} {paths:?}"
        );
    }
}

// Catches: Directory lifecycle events attributing the wrong actor, failing to
// decode alongside existing `organization_membership.*` events, or bypassing
// Owner-only inspection.
#[tokio::test]
async fn directory_lifecycle_events_record_and_inspect_for_owners_only() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let db = fixture.database();
    let org = OrganizationModule::new(db.clone());
    let owner = context("evt-owner", OrganizationRole::Owner);
    let member = context("evt-member", OrganizationRole::Member);
    org.provision_login(&owner).await.unwrap();
    org.provision_login(&member).await.unwrap();

    let created_change = DirectoryUserChange::parse(
        "directory",
        Some("POST"),
        [
            "user_name",
            "external_id",
            "name.given_name",
            "name.family_name",
            "email",
        ],
    )
    .unwrap();
    let patch_change = DirectoryUserChange::parse("directory", Some("PATCH"), ["active"]).unwrap();
    let methodless_change =
        DirectoryUserChange::parse("directory", None, ["display_name"]).unwrap();

    let trace_1 = TraceId::parse(&"1".repeat(32)).unwrap();
    let trace_2 = TraceId::parse(&"2".repeat(32)).unwrap();
    let trace_3 = TraceId::parse(&"3".repeat(32)).unwrap();
    let mut tx = db.begin().await.unwrap();
    OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
        .await
        .unwrap();
    for (change, at, trace) in [
        (&created_change, 100, &trace_1),
        (&patch_change, 200, &trace_2),
        (&methodless_change, 300, &trace_3),
    ] {
        OrganizationModule::record_directory_user_changed_in_transaction(
            &mut tx,
            member.actor().user_id(),
            change,
            UnixNanos::new(at),
            trace,
        )
        .await
        .unwrap();
    }
    tx.commit().await.unwrap();

    assert!(matches!(
        org.list_lifecycle_events(member.actor()).await,
        Err(Error::PermissionDenied(Denial::OrganizationOwnerRequired))
    ));

    let events = org.list_lifecycle_events(owner.actor()).await.unwrap();
    assert!(events.iter().any(|e| {
        e.action == OrganizationLifecycleAction::Created
            && e.action.channel().is_none()
            && e.action.request_method().is_none()
            && e.action.changed_field_paths() == ["role", "enabled"]
    }));
    let dir_events: Vec<_> = events
        .iter()
        .filter(|e| e.action.as_str() == "directory.user_changed")
        .collect();
    let [first, second, third] = dir_events.as_slice() else {
        panic!("expected 3 directory events, got {}", dir_events.len());
    };
    assert_eq!(first.actor_user_id.as_str(), "coral:lifecycle");
    assert_eq!(&first.target_user_id, member.actor().user_id());
    assert_eq!(first.outcome, LifecycleOutcome::Accepted);
    assert_eq!(first.occurred_at, UnixNanos::new(100));
    assert_eq!(first.trace_id, trace_1);
    assert_eq!(first.action.channel(), Some("directory"));
    assert_eq!(first.action.request_method(), Some("POST"));
    assert_eq!(
        first.action.changed_field_paths(),
        [
            "user_name",
            "external_id",
            "name.given_name",
            "name.family_name",
            "email",
        ]
    );
    assert_eq!(second.action.request_method(), Some("PATCH"));
    assert_eq!(second.action.changed_field_paths(), ["active"]);
    assert_eq!(third.action.request_method(), None);
    assert_eq!(third.action.changed_field_paths(), ["display_name"]);
}

// Catches: corrupt persisted `organization_lifecycle_events` rows decoding
// silently instead of failing closed with CorruptData / EventFields.
#[tokio::test]
async fn corrupt_directory_lifecycle_event_rows_fail_closed() {
    let owner = context("corrupt-owner", OrganizationRole::Owner);
    let cases = [
        (
            "00000000-0000-0000-0000-000000000001",
            "directory.user_changed",
            None,
            None,
            Some("[\"email\"]"),
            false,
        ),
        (
            "00000000-0000-0000-0000-000000000002",
            "directory.user_changed",
            Some("directory"),
            None,
            None,
            false,
        ),
        (
            "00000000-0000-0000-0000-000000000003",
            "directory.user_changed",
            Some("directory"),
            None,
            Some("[]"),
            false,
        ),
        (
            "00000000-0000-0000-0000-000000000004",
            "directory.user_changed",
            Some("directory"),
            Some("bad"),
            Some("[\"email\"]"),
            false,
        ),
        (
            "00000000-0000-0000-0000-000000000005",
            "directory.user_changed",
            Some("directory"),
            None,
            Some("not-json"),
            true,
        ),
        (
            "00000000-0000-0000-0000-000000000006",
            "organization_membership.created",
            Some("directory"),
            None,
            None,
            false,
        ),
    ];

    for (id, action, channel, method, paths, expect_event_fields) in cases {
        let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
        let db = fixture.database();
        let org = OrganizationModule::new(db.clone());
        org.provision_login(&owner).await.unwrap();
        let mut tx = db.begin().await.unwrap();
        tx.execute(
            Query::insert()
                .into_table(Alias::new("organization_lifecycle_events"))
                .columns(
                    [
                        "id",
                        "actor_user_id",
                        "target_user_id",
                        "action",
                        "occurred_at_unix_nanos",
                        "trace_id",
                        "channel",
                        "request_method",
                        "changed_field_paths",
                    ]
                    .map(Alias::new),
                )
                .values_panic([
                    id.into(),
                    "coral:lifecycle".into(),
                    "target-user".into(),
                    action.into(),
                    400_i64.into(),
                    "4".repeat(32).into(),
                    channel.into(),
                    method.into(),
                    paths.into(),
                ])
                .to_owned(),
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        let err = org.list_lifecycle_events(owner.actor()).await.unwrap_err();
        if expect_event_fields {
            assert!(matches!(err, Error::EventFields(_)), "{id}: {err:?}");
        } else {
            assert!(matches!(err, Error::CorruptData(_)), "{id}: {err:?}");
        }
    }
}

// Catches: WorkspaceModule removal precheck or preparation allowing Owner
// removal of an active Directory-managed User while Configured, failing to
// allow removal once suspended, blocking non-managed Users, or keeping the
// lock active after explicit switch-off.
async fn assert_removal_blocked_active(
    db: &coral_db::Database,
    workspaces: &WorkspaceModule,
    owner: &ChangeContext,
    target: &UserId,
) {
    let mut read_tx = db.begin_read_snapshot().await.unwrap();
    let precheck = workspaces
        .precheck_organization_member_removal_in_transaction(
            &mut read_tx,
            owner.actor(),
            target,
            &at_version(1),
            None,
            DirectoryProvisioning::Configured,
        )
        .await;
    assert!(
        matches!(precheck, Err(Error::DirectoryManagedUserActive)),
        "precheck {target}: {precheck:?}"
    );
    read_tx.commit().await.unwrap();

    let err = remove_member_with_provisioning(
        db,
        workspaces,
        owner,
        target,
        &at_version(1),
        DirectoryProvisioning::Configured,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(err, Error::DirectoryManagedUserActive),
        "prepare {target}: {err:?}"
    );
}

#[tokio::test]
async fn organization_removal_refuses_active_directory_managed_users_until_suspended() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let db = fixture.database();
    let org = OrganizationModule::new(db.clone());
    let workspaces = WorkspaceModule::new(db.clone());
    let owner = context("rem-owner", OrganizationRole::Owner);
    let dir_uname = context("rem-dir-uname", OrganizationRole::Member);
    let dir_ext = context("rem-dir-ext", OrganizationRole::Member);
    let sub_only = context("rem-sub-only", OrganizationRole::Member);
    for actor in [&owner, &dir_uname, &dir_ext, &sub_only] {
        org.provision_login(actor).await.unwrap();
    }
    link_identifier(
        &db,
        dir_uname.actor().user_id(),
        "directory_user_name",
        "uname@corp",
    )
    .await;
    link_identifier(
        &db,
        dir_ext.actor().user_id(),
        "directory_external_id",
        "ext-rem-1",
    )
    .await;
    link_identifier(&db, sub_only.actor().user_id(), "subject", "sub-rem-1").await;

    let before = list_memberships(&org, owner.actor()).await.unwrap();
    let events_before = org
        .list_lifecycle_events(owner.actor())
        .await
        .unwrap()
        .len();
    for target in [dir_uname.actor().user_id(), dir_ext.actor().user_id()] {
        assert_removal_blocked_active(&db, &workspaces, &owner, target).await;
    }

    link_identifier(
        &db,
        owner.actor().user_id(),
        "directory_user_name",
        "owner@corp",
    )
    .await;
    let last_owner = remove_member_with_provisioning(
        &db,
        &workspaces,
        &owner,
        owner.actor().user_id(),
        &at_version(1),
        DirectoryProvisioning::Configured,
    )
    .await
    .unwrap_err();
    assert!(matches!(last_owner, Error::LastOrganizationOwner));
    assert_eq!(list_memberships(&org, owner.actor()).await.unwrap(), before);
    assert_eq!(
        org.list_lifecycle_events(owner.actor())
            .await
            .unwrap()
            .len(),
        events_before
    );

    remove_member_with_provisioning(
        &db,
        &workspaces,
        &owner,
        sub_only.actor().user_id(),
        &at_version(1),
        DirectoryProvisioning::Configured,
    )
    .await
    .unwrap();
    let suspended = set_upstream(&db, dir_uname.actor().user_id(), true, 30).await;
    remove_member_with_provisioning(
        &db,
        &workspaces,
        &owner,
        dir_uname.actor().user_id(),
        &IfMatch::version(suspended.version),
        DirectoryProvisioning::Configured,
    )
    .await
    .unwrap();
    remove_member_with_provisioning(
        &db,
        &workspaces,
        &owner,
        dir_ext.actor().user_id(),
        &at_version(1),
        DirectoryProvisioning::Unconfigured,
    )
    .await
    .unwrap();
}

// Catches: `create_or_readd_directory_member_in_transaction` failing to reset
// role/revision on re-add or mutating on `MembershipAlreadyExists`,
// `latest_lifecycle_event_times_in_transaction` issuing N+1 queries, or
// `directory_memberships_page_query` failing on unclamped `limit = u64::MAX`
// or empty/overlong email filters.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "covers Workspace-owned Directory membership, authority hold, batched timestamp, and paging primitives"
)]
async fn directory_member_primitives_holds_batched_timestamps_and_page_clamps() {
    use crate::OrganizationMembershipState;
    use crate::organization_member_repository::{
        DirectoryMembershipFilter, directory_memberships_page_query,
    };
    use coral_db::Version;
    use sea_query::Expr;

    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let db = fixture.database();
    let org = OrganizationModule::new(db.clone());
    let workspaces = WorkspaceModule::new(db.clone());
    let trace_id = TraceId::parse(&"e".repeat(32)).unwrap();

    let owner = context(
        "00000000-0000-0000-0000-000000000001",
        OrganizationRole::Owner,
    );
    let removed_owner_ctx = context(
        "00000000-0000-0000-0000-000000000004",
        OrganizationRole::Owner,
    );
    let active_id = user("00000000-0000-0000-0000-000000000002");
    let suspended_id = user("00000000-0000-0000-0000-000000000003");
    let removed_owner = removed_owner_ctx.actor().user_id().clone();
    let empty_email_id = user("00000000-0000-0000-0000-000000000005");

    // Seed two Owners so one can be removed and later re-added as Member.
    org.provision_login(&owner).await.unwrap();
    org.provision_login(&removed_owner_ctx).await.unwrap();

    // Absent hold, active create, suspended create, and duplicate denial with zero writes.
    {
        let mut tx = db.begin().await.unwrap();
        assert_eq!(
            OrganizationModule::hold_membership_state_in_transaction(&mut tx, &active_id)
                .await
                .unwrap(),
            OrganizationMembershipState::Absent
        );
        let active = OrganizationModule::create_or_readd_directory_member_in_transaction(
            &mut tx,
            &active_id,
            true,
            UnixNanos::new(100),
            &trace_id,
        )
        .await
        .unwrap();
        assert_eq!(active.role(), OrganizationRole::Member);
        assert!(active.enabled());
        let suspended = OrganizationModule::create_or_readd_directory_member_in_transaction(
            &mut tx,
            &suspended_id,
            false,
            UnixNanos::new(101),
            &trace_id,
        )
        .await
        .unwrap();
        assert_eq!(suspended.role(), OrganizationRole::Member);
        assert!(suspended.upstream_disabled());
        let OrganizationMembershipState::Current(held) =
            OrganizationModule::hold_membership_state_in_transaction(&mut tx, &active_id)
                .await
                .unwrap()
        else {
            panic!("expected Current membership");
        };
        assert_eq!(held, active);
        tx.commit().await.unwrap();
    }

    let events_before = org.list_lifecycle_events(owner.actor()).await.unwrap();
    assert!(events_before.iter().any(|e| {
        e.target_user_id == active_id
            && e.actor_user_id.as_str() == "coral:lifecycle"
            && e.action == OrganizationLifecycleAction::Created
    }));
    {
        let mut tx = db.begin().await.unwrap();
        assert!(matches!(
            OrganizationModule::create_or_readd_directory_member_in_transaction(
                &mut tx,
                &active_id,
                true,
                UnixNanos::new(102),
                &trace_id,
            )
            .await,
            Err(Error::MembershipAlreadyExists)
        ));
    }
    let events_after = org.list_lifecycle_events(owner.actor()).await.unwrap();
    assert_eq!(events_after, events_before);

    // Removing an Owner and re-adding via Directory resets role to Member and bumps revision.
    remove_member_with_provisioning(
        &db,
        &workspaces,
        &owner,
        &removed_owner,
        &at_version(1),
        DirectoryProvisioning::Unconfigured,
    )
    .await
    .unwrap();
    {
        let mut tx = db.begin().await.unwrap();
        assert_eq!(
            OrganizationModule::hold_membership_state_in_transaction(&mut tx, &removed_owner)
                .await
                .unwrap(),
            OrganizationMembershipState::Removed {
                upstream_disabled: false,
            }
        );
        let readded = OrganizationModule::create_or_readd_directory_member_in_transaction(
            &mut tx,
            &removed_owner,
            false,
            UnixNanos::new(110),
            &trace_id,
        )
        .await
        .unwrap();
        assert_eq!(readded.role(), OrganizationRole::Member);
        assert!(readded.upstream_disabled());
        assert_eq!(readded.version(), Version::new(3).unwrap());
        tx.commit().await.unwrap();
    }

    // Constant SQL statement count proof for `latest_lifecycle_event_times_in_transaction`.
    let mut extra_ids = vec![active_id.clone(), suspended_id.clone()];
    for idx in 10..18_u32 {
        let id = user(&format!("00000000-0000-0000-0000-0000000000{idx:02}"));
        let mut tx = db.begin().await.unwrap();
        OrganizationModule::create_or_readd_directory_member_in_transaction(
            &mut tx,
            &id,
            true,
            UnixNanos::new(200 + i64::from(idx)),
            &trace_id,
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        extra_ids.push(id);
    }
    let measure = |ids: &[UserId]| {
        let db = db.clone();
        let fixture = &fixture;
        let ids = ids.to_vec();
        async move {
            let refs: Vec<&UserId> = ids.iter().collect();
            let mut snap = db.begin_read_snapshot().await.unwrap();
            let before = fixture.statements_sent();
            let map =
                OrganizationModule::latest_lifecycle_event_times_in_transaction(&mut snap, &refs)
                    .await
                    .unwrap();
            let delta = fixture.statements_sent() - before;
            snap.commit().await.unwrap();
            (delta, map)
        }
    };
    let (small_stmts, small_map) = measure(&[active_id.clone(), suspended_id.clone()]).await;
    let (large_stmts, large_map) = measure(&extra_ids).await;
    assert_eq!(small_stmts, large_stmts);
    assert_eq!(small_map.get(&active_id), Some(&UnixNanos::new(100)));
    assert_eq!(large_map.len(), extra_ids.len());

    // `directory_memberships_page_query` clamps `limit = u64::MAX` safely on
    // SQLite & PostgreSQL and short-circuits empty/whitespace/overlong email.
    {
        let mut tx = db.begin().await.unwrap();
        OrganizationModule::create_or_readd_directory_member_in_transaction(
            &mut tx,
            &empty_email_id,
            true,
            UnixNanos::new(120),
            &trace_id,
        )
        .await
        .unwrap();
        OrganizationModule::refresh_profile_in_transaction(
            &mut tx,
            &empty_email_id,
            VerifiedUserProfile::new(Some("Blank"), Some(""), Some(true), None),
            UnixNanos::new(121),
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }
    let mut snap = db.begin_read_snapshot().await.unwrap();
    let (total, page) = directory_memberships_page_query(
        &mut snap,
        &DirectoryMembershipFilter::default(),
        |_| Expr::val(true),
        0,
        u64::MAX,
    )
    .await
    .unwrap();
    assert!(total >= 4);
    assert_eq!(u64::try_from(page.len()).unwrap(), total);
    let (total_past, empty_past) = directory_memberships_page_query(
        &mut snap,
        &DirectoryMembershipFilter::default(),
        |_| Expr::val(true),
        u64::MAX,
        10,
    )
    .await
    .unwrap();
    assert_eq!(total_past, total);
    assert_eq!(empty_past, Vec::new());
    let overlong = format!("{}@example.test", "a".repeat(320));
    for bad_email in ["", "   ", overlong.as_str()] {
        let (count, rows) = directory_memberships_page_query(
            &mut snap,
            &DirectoryMembershipFilter {
                email: Some(bad_email),
                ..DirectoryMembershipFilter::default()
            },
            |_| Expr::val(true),
            0,
            50,
        )
        .await
        .unwrap();
        assert_eq!((count, rows.len()), (0, 0), "bad email {bad_email:?}");
    }
    snap.commit().await.unwrap();
}
