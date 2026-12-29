//! Private Tools in `coral-run`: authoring (`coral.addCustomTool`,
//! `coral.updateCustomTool`, `coral.removeCustomTool`), admission, invocation,
//! error propagation, policy resolution, rule cleanup, and nested calls.
use super::provider_setup::{AdminScope, RunEndsAfterPreparation, final_value};
use super::*;
use crate::approval::ApprovalDecision;
use coral_tools::{LifecycleAction as PrivateToolLifecycleAction, PrivateTool};
use serde_json::{Value, json};
use std::fmt::Write as _;

/// A Workspace wired with one V8 engine + single `RunExecutor`, `PrivateToolModule`,
/// `SearchIndex`, plus an Owner, Member, and registered Agent.
struct PrivateScope {
    fixture: TestModules,
    workspace_id: coral_workspace::WorkspaceId,
    owner: AuthenticatedPrincipal,
    member: AuthenticatedPrincipal,
    agent: AuthenticatedPrincipal,
    private_tools: PrivateToolModule,
    index: coral_search::SearchIndex,
}

impl PrivateScope {
    async fn new(user: &str) -> Self {
        Self::with_observer(user, Arc::new(NoopInvocationObserver)).await
    }

    async fn with_observer(user: &str, observer: Arc<dyn InvocationObserver>) -> Self {
        let upstream = Arc::new(ScriptedUpstream::json(200, json!({})));
        let mut fixture =
            TestModules::with_invocation_adapters(v8_engine(), upstream, observer).await;
        let (workspace_id, owner) = fixture.user_scope(user, "Private tools").await;
        let owner_user = owner.authenticated_user().unwrap().clone();
        let mut tx = fixture.database.begin().await.unwrap();
        fixture
            .providers
            .install_coral_defined_in_transaction(
                &mut tx,
                &change(owner_user.clone(), 11, '2'),
                &workspace_id,
                coral_provider::CoralDefinedProvider::Builtin,
            )
            .await
            .expect("install Built-in Provider")
            .skip_search();
        tx.commit().await.unwrap();

        let compiler = coral_run_executor::testing::LazyTestCompiler::client();
        let private_tools = PrivateToolModule::with_compiler_client(
            fixture.database.clone(),
            fixture.workspaces.clone(),
            compiler,
            coral_test_support::TEST_COMPILATION_TIMEOUT,
        );
        let index =
            coral_search::SearchIndex::new(fixture.database.clone(), Duration::from_secs(3_600));
        fixture.runs = fixture
            .runs
            .clone()
            .with_private_tools(crate::PrivateTools::new(
                private_tools.clone(),
                index.clone(),
            ));
        // Single serve() call — avoids spawning duplicate RunExecutors.
        fixture.serve().await;

        let member_user = organization_user(
            fixture.database.clone(),
            &format!("{user}-member"),
            OrganizationRole::Member,
        )
        .await;
        fixture
            .workspaces
            .set_membership(
                &change(owner_user, 14, '5'),
                &workspace_id,
                &member_user,
                WorkspaceRole::Member,
            )
            .await
            .expect("add Member");
        let agent = registered_agent(&fixture.workspaces, &owner, &workspace_id).await;
        Self {
            fixture,
            workspace_id,
            owner,
            member: AuthenticatedPrincipal::user(member_user),
            agent,
            private_tools,
            index,
        }
    }

    fn owner_user(&self) -> AuthenticatedUser {
        self.owner.authenticated_user().unwrap().clone()
    }

    fn reader<'a>(&'a self, principal: &'a AuthenticatedPrincipal) -> &'a AuthenticatedPrincipal {
        if principal.authenticated_user().is_some() {
            principal
        } else {
            &self.owner
        }
    }

    async fn start(&self, actor: &AuthenticatedPrincipal, source: &str) -> crate::RunId {
        self.fixture
            .runs
            .start(actor, &self.workspace_id, submission(source))
            .await
            .expect("accept Program")
            .run_id()
            .clone()
    }

    async fn terminal(
        &self,
        actor: &AuthenticatedPrincipal,
        run: &crate::RunId,
    ) -> crate::RunUpdate {
        wait_for_terminal(&self.fixture.runs, actor, &self.workspace_id, run).await
    }

    async fn run(&self, principal: &AuthenticatedPrincipal, source: &str) -> (crate::RunId, Value) {
        let run = self.start(principal, source).await;
        let value = final_value(&self.terminal(principal, &run).await);
        (run, value)
    }

    async fn approve(&self, actor: &AuthenticatedPrincipal, run: &crate::RunId) {
        let approvals = self.fixture.approvals();
        let request = wait_for_approval(&approvals, actor, &self.workspace_id, run).await;
        approvals
            .decide(
                actor,
                &self.workspace_id,
                &request.id,
                ApprovalDecision::Approve,
                None,
                &TraceId::parse(&"d".repeat(32)).unwrap(),
            )
            .await
            .expect("approve");
    }

    async fn set_builtin_access(&self, tool_key: &str, state: ToolAccessState) {
        let builtin = self
            .fixture
            .providers
            .builtin_provider(&self.workspace_id)
            .await
            .unwrap()
            .unwrap();
        self.fixture
            .policies
            .set_access_state(
                &change(self.owner_user(), 12, '3'),
                ToolPolicyTarget::new(
                    self.workspace_id.clone(),
                    builtin,
                    ToolKey::parse(tool_key).unwrap(),
                ),
                state,
            )
            .await
            .unwrap();
    }

    async fn save_direct(
        &self,
        actor: &AuthenticatedPrincipal,
        workspace: &coral_workspace::WorkspaceId,
        path: &str,
        description: &str,
        source: &str,
        default_access: Option<ToolAccessState>,
    ) -> PrivateTool {
        self.private_tools
            .save(
                &private_tool_change(actor.clone(), 50, '4'),
                workspace,
                PrivateToolSave::new(
                    PrivateToolPath::parse(path).unwrap(),
                    AuthoredToolDescription::parse(description).unwrap(),
                    AuthoredToolSource::parse(source).unwrap(),
                )
                .declaring_default(default_access),
            )
            .await
            .expect("save Private Tool directly")
    }

    async fn private_provider(&self) -> coral_provider::Provider {
        self.fixture
            .providers
            .inspect_authored_tool_provider(
                &self.owner_user(),
                &self.workspace_id,
                coral_catalog::AuthoredToolKind::Private,
            )
            .await
            .expect("Private Provider installed")
    }

    async fn private_policy_target(&self, tool: &PrivateTool) -> ToolPolicyTarget {
        let provider = self.private_provider().await;
        ToolPolicyTarget::new(
            self.workspace_id.clone(),
            provider.id().clone(),
            tool.id().tool_key(),
        )
    }

    async fn assert_admission_refused(
        &self,
        actor: &AuthenticatedPrincipal,
        source: &str,
    ) -> String {
        match self
            .fixture
            .runs
            .start(actor, &self.workspace_id, submission(source))
            .await
        {
            Err(Error::ProgramAdmission(message)) => message,
            other => panic!("expected ProgramAdmission error for {source:?}, got {other:?}"),
        }
    }

    async fn invocation_paths(&self, run: &crate::RunId) -> Vec<String> {
        let mut paths: Vec<String> = self
            .fixture
            .invocation_rows(&self.workspace_id, run)
            .await
            .into_iter()
            .map(|row| row.call_path)
            .collect();
        paths.sort();
        paths
    }
}

// 1.1: Per-Principal authoring, isolation, cross-principal boundaries, and removal without rules.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "verifies Owner, Member, and Agent authoring, concurrent namespace isolation, cross-principal refusal, and removal on one warm fixture"
)]
async fn per_principal_authoring_isolation_and_removal_without_rules() {
    let ps = PrivateScope::new("user:pt-principals").await;
    let owner = ps.owner.clone();
    let principals = [
        ("owner", owner.clone()),
        ("member", ps.member.clone()),
        ("agent", ps.agent.clone()),
    ];

    for (label, principal) in &principals {
        let source = format!(
            "function greet({{ name }}: {{ name: string }}) {{ return `{label}:${{name}}`; }}\n\
             return await coral.addCustomTool({{ path: 'people.greet', description: 'Greet {label}', source: greet }});"
        );
        let (run, result) = ps.run(principal, &source).await;
        assert!(
            ps.fixture
                .approvals()
                .list_for_run(ps.reader(principal), &ps.workspace_id, &run)
                .await
                .unwrap()
                .is_empty(),
            "{label}: no approval required"
        );
        assert_eq!(
            result.pointer("/data/call_path"),
            Some(&json!("coral.private.people.greet")),
            "{label}"
        );
        let declaration = result
            .pointer("/data/declaration")
            .and_then(Value::as_str)
            .expect("declaration string");
        assert!(
            declaration.contains("name: string"),
            "{label}: declaration missing parameter signature: {declaration}"
        );
        let entries = ps
            .fixture
            .runs
            .activity_entries(
                ps.reader(principal),
                &ps.workspace_id,
                &run,
                &crate::RunEntryWindow::Start,
                &crate::RunEntryLevel::Every,
                100,
                None,
            )
            .await
            .unwrap();
        let invocation_count = entries
            .entries
            .iter()
            .filter(|e| matches!(e, crate::RunEntry::Invocation(_)))
            .count();
        assert_eq!(invocation_count, 1, "{label}: expected 1 Invocation");
    }

    for (label, principal) in &principals {
        let (_, result) = ps
            .run(
                principal,
                "const greeted = await coral.private.people.greet({ name: 'Ada' });\n\
                 const removed = await coral.removeCustomTool({ path: 'people.greet' });\n\
                 return { greeted, removed };",
            )
            .await;
        assert_eq!(result.get("greeted"), Some(&json!(format!("{label}:Ada"))));
        assert_eq!(
            result.pointer("/removed/data/call_path"),
            Some(&json!("coral.private.people.greet"))
        );
        ps.assert_admission_refused(
            principal,
            "return await coral.private.people.greet({ name: 'Ada' });",
        )
        .await;
    }

    // Cross-principal isolation: Owner adds `people.greet` ("hello Ada"); neither
    // Member nor Agent can update or remove it, and each can add/invoke/remove
    // their own `people.greet` ("bye Ada", rev 1) without affecting Owner's tool.
    ps.run(
        &owner,
        "function greet({ name }: { name: string }) { return `hello ${name}`; }\n\
         return await coral.addCustomTool({ path: 'people.greet', description: 'Owner greet', source: greet });",
    )
    .await;

    for (label, other) in [("member", &ps.member), ("agent", &ps.agent)] {
        let (_, checks) = ps
            .run(
                other,
                r"
                function otherGreet({ name }: { name: string }) { return `bye ${name}`; }
                let updateCode = null;
                try {
                    await coral.updateCustomTool({ path: 'people.greet', description: 'Hijack', source: otherGreet });
                } catch (e) {
                    if (!(e instanceof coral.ToolError)) throw e;
                    updateCode = e.code;
                }
                let removeCode = null;
                try {
                    await coral.removeCustomTool({ path: 'people.greet' });
                } catch (e) {
                    if (!(e instanceof coral.ToolError)) throw e;
                    removeCode = e.code;
                }
                const added = await coral.addCustomTool({ path: 'people.greet', description: 'Own greet', source: otherGreet });
                return { updateCode, removeCode, added };
                ",
            )
            .await;
        assert_eq!(
            checks.get("updateCode"),
            Some(&json!("private_tool_not_found")),
            "{label}"
        );
        assert_eq!(
            checks.get("removeCode"),
            Some(&json!("private_tool_not_found")),
            "{label}"
        );
        assert_eq!(checks.pointer("/added/data/revision"), Some(&json!(1)));

        let (_, own) = ps
            .run(
                other,
                "const out = await coral.private.people.greet({ name: 'Ada' });\n\
                 await coral.removeCustomTool({ path: 'people.greet' });\n\
                 return out;",
            )
            .await;
        assert_eq!(own, json!("bye Ada"), "{label}");
    }

    let (_, owner_still) = ps
        .run(
            &owner,
            "return await coral.private.people.greet({ name: 'Ada' });",
        )
        .await;
    assert_eq!(owner_still, json!("hello Ada"));
}

// 1.2 & 1.6: Advisory type diagnostics vs. invalid tools/paths, and same-Run call semantics.
#[tokio::test]
async fn advisory_diagnostics_invalid_paths_and_same_run_call_semantics() {
    let ps = PrivateScope::new("user:pt-diag-same-run").await;
    let owner = ps.owner.clone();

    // --- 1.6: Same-Run call semantics ---
    ps.assert_admission_refused(
        &owner,
        "function saved({ name }: { name: string }) { return `hello ${name}`; }\n\
         await coral.addCustomTool({ path: 'people.greet', description: 'Greet', source: saved });\n\
         return await coral.private.people.greet({ name: 'Ada' });",
    )
    .await;
    ps.assert_admission_refused(
        &owner,
        "return await coral.private.people.greet({ name: 'Ada' });",
    )
    .await;

    let (_, same_run) = ps
        .run(
            &owner,
            "function saved({ name }: { name: string }) { return `hello ${name}`; }\n\
             const direct = saved({ name: 'Ada' });\n\
             await coral.addCustomTool({ path: 'people.greet', description: 'Greet', source: saved });\n\
             return direct;",
        )
        .await;
    assert_eq!(same_run, json!("hello Ada"));

    // --- 1.2: Advisory diagnostics, invalid paths, and syntax/import refusal ---
    ps.save_direct(
        &owner,
        &ps.workspace_id,
        "people.count",
        "Count people",
        "export default function count() { return 1; }",
        None,
    )
    .await;

    let (_, results) = ps
        .run(
            &owner,
            r"
            function badTypes() {
                const n: number = 'one';
                return n;
            }
            function fine() { return 1; }
            const laterGreet = await coral.private.people.greet({ name: 'Grace' });
            const typed = await coral.addCustomTool({
                path: 'people.typed',
                description: 'Has advisory error',
                source: badTypes,
            });
            const catchCall = async (path: string) => {
                try {
                    await coral.addCustomTool({ path, description: 'Invalid', source: fine });
                    return { ok: true };
                } catch (e) {
                    if (!(e instanceof coral.ToolError)) throw e;
                    return { code: e.code, message: e.message };
                }
            };
            const malformed = await catchCall('1bad');
            const collision = await catchCall('people');
            return { laterGreet, typed, malformed, collision };
            ",
        )
        .await;

    assert_eq!(results.get("laterGreet"), Some(&json!("hello Grace")));
    assert_eq!(
        results.pointer("/typed/data/diagnostics/0/category"),
        Some(&json!("error"))
    );
    for key in ["malformed", "collision"] {
        assert_eq!(
            results.pointer(&format!("/{key}/code")),
            Some(&json!("invalid_input")),
            "{key}: {results}"
        );
        let msg = results
            .pointer(&format!("/{key}/message"))
            .and_then(Value::as_str)
            .unwrap();
        assert!(
            msg.contains("`path`"),
            "{key}: message should mention `path`: {msg}"
        );
    }

    ps.assert_admission_refused(
        &owner,
        "const saved = (\nreturn await coral.addCustomTool({ path: 'people.syntax', description: 'Bad', source: saved });",
    )
    .await;
    ps.assert_admission_refused(
        &owner,
        "import x from 'y';\nfunction saved() { return x; }\nreturn await coral.addCustomTool({ path: 'people.imported', description: 'Bad', source: saved });",
    )
    .await;
    for path in ["people.syntax", "people.imported", "people"] {
        ps.assert_admission_refused(&owner, &format!("return await coral.private.{path}();"))
            .await;
    }
}

// 1.3 & 1.4: Approval-gated authoring, persistence across failed Runs, and immediate search indexing.
#[tokio::test]
async fn approval_gated_authoring_failed_run_persistence_and_immediate_search_indexing() {
    let ps = PrivateScope::new("user:pt-approval-persist").await;
    let owner = ps.owner.clone();

    // --- 1.3: Approval-gated authoring ---
    ps.set_builtin_access("addCustomTool", ToolAccessState::ApprovalRequired)
        .await;
    let approved_run = ps
        .start(
            &owner,
            "function greet({ name }: { name: string }) { return `hi ${name}`; }\n\
             return await coral.addCustomTool({ path: 'people.approved', description: 'Approved greet', source: greet });",
        )
        .await;
    wait_for_approval(
        &ps.fixture.approvals(),
        &owner,
        &ps.workspace_id,
        &approved_run,
    )
    .await;
    ps.approve(&owner, &approved_run).await;
    let saved = final_value(&ps.terminal(&owner, &approved_run).await);
    assert_eq!(
        saved.pointer("/data/call_path"),
        Some(&json!("coral.private.people.approved"))
    );

    // --- 1.4: Persistence across failed Runs & immediate search indexing ---
    ps.set_builtin_access("addCustomTool", ToolAccessState::Enabled)
        .await;
    let failed_run = ps
        .start(
            &owner,
            "function greet({ name }: { name: string }) { return `hello ${name}`; }\n\
             await coral.addCustomTool({ path: 'people.greet', description: 'greet person', source: greet });\n\
             throw new Error('boom after save');",
        )
        .await;
    let terminal = ps.terminal(&owner, &failed_run).await;
    assert!(
        matches!(
            terminal.terminal_outcome(),
            Some(RunTerminalOutcome::Failed { .. })
        ),
        "{terminal:?}"
    );

    // Wait for the post-commit SearchIndex notification without running reconcile().
    ps.index.settled().await;

    let (_, check) = ps
        .run(
            &owner,
            "const approved = await coral.private.people.approved({ name: 'Ada' });\n\
             const persisted = await coral.private.people.greet({ name: 'Ada' });\n\
             const searched = await coral.search({ query: 'greet person' });\n\
             return { approved, persisted, searched };",
        )
        .await;
    assert_eq!(check.get("approved"), Some(&json!("hi Ada")));
    assert_eq!(check.get("persisted"), Some(&json!("hello Ada")));
    let hits = check
        .pointer("/searched/data/hits")
        .and_then(Value::as_array)
        .expect("search hits");
    assert!(
        hits.iter()
            .any(|h| h.get("call_path") == Some(&json!("coral.private.people.greet"))),
        "expected coral.private.people.greet in hits: {hits:?}"
    );
}

// 1.5, 1.13, 1.14: Admission refuses legacy roots & reports nearest suggestions,
// and a Run ending during save compilation commits nothing.
#[tokio::test]
async fn admission_diagnostics_and_run_ending_during_save_compilation() {
    let ps = PrivateScope::new("user:pt-admission-timeout").await;
    let owner = ps.owner.clone();

    ps.save_direct(
        &owner,
        &ps.workspace_id,
        "old.workspace",
        "Legacy workspace root",
        "export default async () => coral.workspace.search({});",
        None,
    )
    .await;
    ps.save_direct(
        &owner,
        &ps.workspace_id,
        "old.functions",
        "Legacy functions root",
        "export default async () => coral.functions.people.greet({});",
        None,
    )
    .await;
    ps.save_direct(
        &owner,
        &ps.workspace_id,
        "people.greetPerson",
        "Greet a person",
        "export default function greetPerson() { return 'hi'; }",
        None,
    )
    .await;

    let runs_before = ps.fixture.runs.count_runs().await.unwrap();

    // --- 1.13: Legacy roots refused in Programs & stored tools ---
    for (source, expected_prefix) in [
        (
            "return await coral.workspace.search({});",
            "Program:1:14: coral.workspace.search names no Tool that you can call.",
        ),
        (
            "return await coral.saveFunction({});",
            "Program:1:14: coral.saveFunction names no Tool that you can call.",
        ),
        (
            "return await coral.functions.people.greet({});",
            "Program:1:14: coral.functions.people.greet names no Tool that you can call.",
        ),
        (
            "return await coral.private.old.workspace();",
            "Private Tool coral.private.old.workspace:1:28: coral.workspace.search names no Tool that you can call.",
        ),
        (
            "return await coral.private.old.functions();",
            "Private Tool coral.private.old.functions:1:28: coral.functions.people.greet names no Tool that you can call.",
        ),
    ] {
        let message = ps.assert_admission_refused(&owner, source).await;
        assert!(
            message.starts_with(expected_prefix),
            "{source}: expected prefix {expected_prefix:?}, got {message:?}"
        );
    }

    // --- 1.14: Nearest suggestion and fallback suggestion ---
    assert_eq!(
        ps.assert_admission_refused(&owner, "return await coral.private.people.personGreet();")
            .await,
        "Program:1:14: coral.private.people.personGreet names no Tool that you can call. Nearest: coral.private.people.greetPerson."
    );
    assert_eq!(
        ps.assert_admission_refused(&owner, "return await coral.private.nobody.here();")
            .await,
        "Program:1:14: coral.private.nobody.here names no Tool that you can call. Find one with coral.search."
    );
    assert_eq!(
        ps.fixture.runs.count_runs().await.unwrap(),
        runs_before,
        "refused admissions must create no Runs"
    );

    // --- 1.5: Run ending during save compilation commits nothing ---
    let mut ps_timeout = ps;
    ps_timeout
        .fixture
        .runs
        .set_invocation_observer(Arc::new(RunEndsAfterPreparation {
            clock: ps_timeout.fixture.clock.clone(),
        }));
    ps_timeout.fixture.serve().await;
    let run = ps_timeout
        .start(
            &owner,
            "function greet() { return 'late'; }\n\
             return await coral.addCustomTool({ path: 'people.greet', description: 'Greet', source: greet });",
        )
        .await;
    assert_eq!(
        ps_timeout.terminal(&owner, &run).await.state(),
        RunState::TimedOut
    );
    ps_timeout
        .assert_admission_refused(&owner, "return await coral.private.people.greet();")
        .await;
}

// 1.7 & 1.10: Create-only, replace-only, revision conflicts, lifecycle events,
// and Private Tools authoring other Private Tools.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "verifies revision/conflict lifecycle sequence and meta-authoring on one warm fixture"
)]
async fn revisions_conflicts_lifecycle_events_and_nested_authoring() {
    let ps = PrivateScope::new("user:pt-rev-meta").await;
    let owner = ps.owner.clone();

    // --- 1.10: Create-only, replace-only, revision conflicts, lifecycle events ---
    let (_, seq) = ps
        .run(
            &owner,
            r"
            function v1({ name }: { name: string }) { return `v1:${name}`; }
            function v2({ name }: { name: string }) { return `v2:${name}`; }
            function v3({ name }: { name: string }) { return `v3:${name}`; }
            const catchErr = async (fn: () => Promise<unknown>) => {
                try {
                    await fn();
                    return { ok: true };
                } catch (e) {
                    if (!(e instanceof coral.ToolError)) throw e;
                    return { code: e.code, message: e.message };
                }
            };
            const created = await coral.addCustomTool({ path: 'people.greet', description: 'v1', source: v1 });
            const dupAdd = await catchErr(() => coral.addCustomTool({ path: 'people.greet', description: 'dup', source: v2 }));
            const missingUpdate = await catchErr(() => coral.updateCustomTool({ path: 'people.missing', description: 'm', source: v2 }));
            const conflictUpdate = await catchErr(() => coral.updateCustomTool({ path: 'people.greet', description: 'c', source: v2, expectedRevision: 2 }));
            const missingRemove = await catchErr(() => coral.removeCustomTool({ path: 'people.missing' }));
            const rev2 = await coral.updateCustomTool({ path: 'people.greet', description: 'v2', source: v2, expectedRevision: 1 });
            const rev3 = await coral.updateCustomTool({ path: 'people.greet', description: 'v3', source: v3 });
            return { created, dupAdd, missingUpdate, conflictUpdate, missingRemove, rev2, rev3 };
            ",
        )
        .await;

    assert_eq!(
        seq.pointer("/created/data/call_path"),
        Some(&json!("coral.private.people.greet"))
    );
    assert_eq!(seq.pointer("/created/data/revision"), Some(&json!(1)));
    assert_eq!(
        seq.get("dupAdd"),
        Some(&json!({
            "code": "private_tool_exists",
            "message": "A Private Tool already exists at `path`: coral.private.people.greet is one of your tools; change it with coral.updateCustomTool, or choose another path",
        }))
    );
    assert_eq!(
        seq.get("missingUpdate"),
        Some(&json!({
            "code": "private_tool_not_found",
            "message": "Private Tool was not found",
        }))
    );
    assert_eq!(
        seq.get("conflictUpdate"),
        Some(&json!({
            "code": "private_tool_revision_conflict",
            "message": "Private Tool changed since the expected revision at `expectedRevision`: the current revision is 1",
        }))
    );
    assert_eq!(
        seq.get("missingRemove"),
        Some(&json!({
            "code": "private_tool_not_found",
            "message": "Private Tool was not found",
        }))
    );
    assert_eq!(seq.pointer("/rev2/data/revision"), Some(&json!(2)));
    assert_eq!(seq.pointer("/rev3/data/revision"), Some(&json!(3)));

    let (_, after) = ps
        .run(
            &owner,
            "const greeted = await coral.private.people.greet({ name: 'Ada' });\n\
             const removed = await coral.removeCustomTool({ path: 'people.greet' });\n\
             return { greeted, removed };",
        )
        .await;
    assert_eq!(after.get("greeted"), Some(&json!("v3:Ada")));
    assert_eq!(
        after.pointer("/removed/data/call_path"),
        Some(&json!("coral.private.people.greet"))
    );
    ps.assert_admission_refused(
        &owner,
        "return await coral.private.people.greet({ name: 'Ada' });",
    )
    .await;

    let actions: Vec<_> = ps
        .private_tools
        .list_lifecycle_events(&owner, &ps.workspace_id)
        .await
        .unwrap()
        .into_iter()
        .map(|e| e.action())
        .collect();
    assert_eq!(
        actions,
        vec![
            PrivateToolLifecycleAction::Created,
            PrivateToolLifecycleAction::Replaced,
            PrivateToolLifecycleAction::Replaced,
            PrivateToolLifecycleAction::Deleted,
        ]
    );

    // --- 1.7: Private Tools authoring other Private Tools ---
    let (_, diags) = ps
        .run(
            &owner,
            r"
            function greet({ name }: { name: string }) {
                return `nested ${name}`;
            }
            async function saver() {
                return await coral.addCustomTool({
                    path: 'people.greet',
                    description: 'Nested greet',
                    source: greet,
                });
            }
            async function remover() {
                return await coral.removeCustomTool({ path: 'people.greet' });
            }
            const s = await coral.addCustomTool({ path: 'meta.save', description: 'Save tool', source: saver });
            const r = await coral.addCustomTool({ path: 'meta.remove', description: 'Remove tool', source: remover });
            return [s.data.diagnostics, r.data.diagnostics];
            ",
        )
        .await;
    assert_eq!(diags, json!([[], []]));

    ps.assert_admission_refused(
        &owner,
        "return await coral.private.people.greet({ name: 'Ada' });",
    )
    .await;

    let (_, saved) = ps
        .run(&owner, "return await coral.private.meta.save();")
        .await;
    assert_eq!(
        saved.pointer("/data/call_path"),
        Some(&json!("coral.private.people.greet"))
    );

    let (_, step) = ps
        .run(
            &owner,
            "const greeted = await coral.private.people.greet({ name: 'Ada' });\n\
             const removed = await coral.private.meta.remove();\n\
             return { greeted, removed };",
        )
        .await;
    assert_eq!(step.get("greeted"), Some(&json!("nested Ada")));
    assert_eq!(
        step.pointer("/removed/data/call_path"),
        Some(&json!("coral.private.people.greet"))
    );
    ps.assert_admission_refused(
        &owner,
        "return await coral.private.people.greet({ name: 'Ada' });",
    )
    .await;
}

// 1.8: Unwired PrivateTools module fails addCustomTool and removeCustomTool with tool_unavailable.
#[tokio::test]
async fn unwired_private_tools_module_returns_tool_unavailable() {
    let scope = AdminScope::new("user:pt-unwired").await;
    let out = scope
        .outcome(submission(
            r"
            function greet() { return 'hi'; }
            let addCode = null;
            try {
                await coral.addCustomTool({ path: 'people.greet', description: 'Greet', source: greet });
            } catch (e) {
                if (!(e instanceof coral.ToolError)) throw e;
                addCode = e.code;
            }
            let removeCode = null;
            try {
                await coral.removeCustomTool({ path: 'people.greet' });
            } catch (e) {
                if (!(e instanceof coral.ToolError)) throw e;
                removeCode = e.code;
            }
            return { addCode, removeCode };
            ",
        ))
        .await;
    assert_eq!(
        out,
        json!({ "addCode": "tool_unavailable", "removeCode": "tool_unavailable" })
    );
}

// 1.9, 1.11, 1.12: Root paths on `coral`, invocation contract (async Promise,
// JSON copy isolation, raw return value), and runtime failure / ToolError propagation.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "verifies root paths, invocation contract, and all 5 runtime failure modes on one warm fixture"
)]
async fn root_paths_invocation_contract_and_runtime_error_propagation() {
    let ps = PrivateScope::new("user:pt-contract-errors").await;
    let owner = ps.owner.clone();

    // Save tools for 1.9, 1.11, and 1.12 directly.
    ps.save_direct(
        &owner,
        &ps.workspace_id,
        "people.greet",
        "Greet a person",
        "export default function greet({ name }: { name: string }) { return `hello ${name}`; }",
        None,
    )
    .await;
    ps.save_direct(
        &owner,
        &ps.workspace_id,
        "people.mutate",
        "Mutate copy",
        "export default function mutate(input: { values: Array<number | undefined> }) {\n\
            input.values.push(4);\n\
            return { seen: input.values, out: [1, undefined, 3] };\n\
        }",
        None,
    )
    .await;
    let failure_tools = [
        (
            "fail.err",
            "export default function f() { throw new Error('boom'); }",
            "tool_failed",
            "boom",
        ),
        (
            "fail.text",
            "export default function f() { throw 'plain text'; }",
            "tool_failed",
            "plain text",
        ),
        (
            "fail.bigint",
            "export default function f(): unknown { return 10n as unknown; }",
            "invalid_tool_result",
            "Tool result is not a JSON value at `result`: it is a bigint; use a number or a string",
        ),
        (
            "fail.large",
            "export default function f() { return 'x'.repeat(20_000_000); }",
            "upstream_result_too_large",
            "Tool result exceeds its limit",
        ),
        (
            "fail.nested",
            "export default async function f() { return await coral.removeCustomTool({ path: 'nothing.here' }); }",
            "private_tool_not_found",
            "Private Tool was not found",
        ),
    ];
    for (path, source, _, _) in &failure_tools {
        ps.save_direct(&owner, &ps.workspace_id, path, "Fails", source, None)
            .await;
    }
    ps.index.reconcile().await;

    // --- 1.11: Invocation contract (isolated 1-Invocation Run) ---
    let (contract_run, contract_out) = ps
        .run(
            &owner,
            "const values = [1, undefined, 2];\n\
             const pending = coral.private.people.mutate({ values });\n\
             const isPromise = pending instanceof Promise;\n\
             const result = await pending;\n\
             const callerIsolated = values.length === 3 && values[0] === 1 && values[1] === undefined && values[2] === 2;\n\
             return { isPromise, callerIsolated, result };",
        )
        .await;
    assert_eq!(contract_out.get("isPromise"), Some(&json!(true)));
    assert_eq!(contract_out.get("callerIsolated"), Some(&json!(true)));
    let expected_raw = json!({ "seen": [1, null, 2, 4], "out": [1, null, 3] });
    assert_eq!(contract_out.get("result"), Some(&expected_raw));

    let contract_rows = ps
        .fixture
        .invocation_rows(&ps.workspace_id, &contract_run)
        .await;
    let [contract_row] = contract_rows.as_slice() else {
        panic!("expected 1 Invocation row, got {contract_rows:?}");
    };
    let contract_detail = ps
        .fixture
        .runs
        .inspect_invocation(&owner, &ps.workspace_id, &contract_row.id)
        .await
        .unwrap();
    assert_eq!(
        contract_detail.summary.call_path,
        "coral.private.people.mutate"
    );
    assert_eq!(contract_detail.arguments, json!({ "values": [1, null, 2] }));
    assert_eq!(
        contract_detail.outcome,
        Some(crate::InvocationOutcome::UpstreamOutcome(expected_raw))
    );

    // --- 1.9 & 1.12: Root paths + all 5 runtime failure modes in one Run ---
    let mut js = String::from(
        "const greeted = await coral.private.people.greet({ name: 'Ada' });\n\
         const described = await coral.search({ paths: ['coral.search', 'coral.private.people.greet'] });\n\
         const errors = [];\n",
    );
    for (path, _, _, _) in &failure_tools {
        writeln!(
            js,
            "try {{ await coral.private.{path}(); errors.push({{ ok: true }}); }} \
             catch (e) {{ if (!(e instanceof coral.ToolError)) throw e; errors.push({{ code: e.code, message: e.message }}); }}"
        )
        .unwrap();
    }
    js.push_str(
        "return { greeted, paths: described.data.descriptions.map((d: { call_path: string }) => d.call_path), errors };",
    );

    let (err_run, out) = ps.run(&owner, &js).await;
    assert_eq!(out.get("greeted"), Some(&json!("hello Ada")));
    assert_eq!(
        out.get("paths"),
        Some(&json!(["coral.search", "coral.private.people.greet"]))
    );
    let errors = out.get("errors").and_then(Value::as_array).unwrap();
    assert_eq!(errors.len(), failure_tools.len());

    let fail_rows: Vec<_> = ps
        .fixture
        .invocation_rows(&ps.workspace_id, &err_run)
        .await
        .into_iter()
        .filter(|row| row.parent_id.is_none() && row.call_path.starts_with("coral.private.fail."))
        .collect();
    assert_eq!(fail_rows.len(), failure_tools.len());

    for ((path, _, expected_code, expected_message), (actual, row)) in
        failure_tools.iter().zip(errors.iter().zip(&fail_rows))
    {
        assert_eq!(
            actual,
            &json!({ "code": expected_code, "message": expected_message }),
            "{path}"
        );
        let detail = ps
            .fixture
            .runs
            .inspect_invocation(&owner, &ps.workspace_id, &row.id)
            .await
            .unwrap();
        assert!(
            matches!(
                detail.outcome,
                Some(crate::InvocationOutcome::CoralFailure { ref code, .. })
                    if code == expected_code
            ),
            "{path}: outer Invocation outcome: {:?}",
            detail.outcome
        );
    }
}

const GREET_CALLING_LIST_PROVIDERS: &str = "export default async function greet({ name }: { name: string }) {\n\
    await coral.listProviders();\n\
    return `hello ${name}`;\n\
}";

const CALL_GREET_CATCHING: &str = "try {\n\
    return await coral.private.people.greet({ name: 'Ada' });\n\
} catch (e) {\n\
    if (!(e instanceof coral.ToolError)) throw e;\n\
    return e.code;\n\
}";

async fn assert_pending_approval_visible(
    ps: &PrivateScope,
    approver: &AuthenticatedPrincipal,
    caller: &AuthenticatedPrincipal,
    run: &crate::RunId,
) -> crate::approval::ApprovalRequest {
    let approvals = ps.fixture.approvals();
    let request = wait_for_approval(&approvals, approver, &ps.workspace_id, run).await;
    assert!(request.actionable, "approval request must be actionable");

    let queue = ps
        .fixture
        .runs
        .required_actions(approver, Some(&ps.workspace_id), None, 10)
        .await
        .unwrap();
    assert!(
        queue.actions.iter().any(|a| {
            a.action.request == crate::RequiredActionRequest::InvocationApproval(request.id.clone())
        }),
        "approval request must appear in required_actions queue"
    );

    let observed = ps
        .fixture
        .runs
        .observe(caller, &ps.workspace_id, run, &immediate(None, 100))
        .await
        .unwrap();
    assert!(
        observed.required_actions().iter().any(|a| {
            a.request == crate::RequiredActionRequest::InvocationApproval(request.id.clone())
        }),
        "approval request must appear in observe().required_actions()"
    );
    assert_eq!(
        ps.invocation_paths(run).await,
        vec!["coral.private.people.greet"],
        "body must not run while waiting for approval"
    );
    request
}

// 1.15 (part 1): Policy resolution matrix — Owner declared defaults, approval approve/decline,
// Owner exact rule overrides, inner Tool policy, and Private Provider kill switch (cases 1-6, 9, 10).
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "verifies cases 1-6, 9, and 10 of the Private Tool policy resolution matrix on one warm engine"
)]
async fn private_tool_policy_matrix_owner_rules_and_kill_switch() {
    let ps = PrivateScope::new("user:pt-policy-owner").await;
    let owner = ps.owner.clone();
    let owner_user = ps.owner_user();
    let ws = ps.workspace_id.clone();
    let both = vec!["coral.listProviders", "coral.private.people.greet"];
    let outer_only = vec!["coral.private.people.greet"];

    let save_greet = async |default_access: Option<ToolAccessState>| {
        ps.save_direct(
            &owner,
            &ws,
            "people.greet",
            "Greet",
            GREET_CALLING_LIST_PROVIDERS,
            default_access,
        )
        .await
    };

    // Case 1: Owner, no declared policy, no gate -> succeeds, both invocations.
    save_greet(None).await;
    let (run, val) = ps.run(&owner, CALL_GREET_CATCHING).await;
    assert_eq!(val, json!("hello Ada"));
    assert_eq!(ps.invocation_paths(&run).await, both);

    // Case 2: Owner, declared "enabled", no gate -> succeeds, both invocations.
    save_greet(Some(ToolAccessState::Enabled)).await;
    let (run, val) = ps.run(&owner, CALL_GREET_CATCHING).await;
    assert_eq!(val, json!("hello Ada"));
    assert_eq!(ps.invocation_paths(&run).await, both);

    // Case 3: Owner, declared "disabled", no gate -> tool_disabled, outer only.
    save_greet(Some(ToolAccessState::Disabled)).await;
    let (run, val) = ps.run(&owner, CALL_GREET_CATCHING).await;
    assert_eq!(val, json!("tool_disabled"));
    assert_eq!(ps.invocation_paths(&run).await, outer_only);

    // Case 4: Owner, declared "approval_required", approved.
    save_greet(Some(ToolAccessState::ApprovalRequired)).await;
    let run = ps.start(&owner, CALL_GREET_CATCHING).await;
    let req = assert_pending_approval_visible(&ps, &owner, &owner, &run).await;
    ps.fixture
        .approvals()
        .decide(
            &owner,
            &ws,
            &req.id,
            ApprovalDecision::Approve,
            None,
            &TraceId::parse(&"1".repeat(32)).unwrap(),
        )
        .await
        .unwrap();
    let val = final_value(&ps.terminal(&owner, &run).await);
    assert_eq!(val, json!("hello Ada"));
    assert_eq!(ps.invocation_paths(&run).await, both);

    // Case 5: Owner, declared "approval_required", declined.
    let run = ps.start(&owner, CALL_GREET_CATCHING).await;
    let req = assert_pending_approval_visible(&ps, &owner, &owner, &run).await;
    ps.fixture
        .approvals()
        .decide(
            &owner,
            &ws,
            &req.id,
            ApprovalDecision::Decline,
            None,
            &TraceId::parse(&"2".repeat(32)).unwrap(),
        )
        .await
        .unwrap();
    let val = final_value(&ps.terminal(&owner, &run).await);
    assert_eq!(val, json!("approval_declined"));
    assert_eq!(ps.invocation_paths(&run).await, outer_only);

    // Case 6: Owner, declared "approval_required", Owner exact rule Enabled -> overrides default.
    let tool = save_greet(Some(ToolAccessState::ApprovalRequired)).await;
    let target = ps.private_policy_target(&tool).await;
    ps.fixture
        .policies
        .set_access_state(
            &change(owner_user.clone(), 60, '6'),
            target,
            ToolAccessState::Enabled,
        )
        .await
        .unwrap();
    let (run, val) = ps.run(&owner, CALL_GREET_CATCHING).await;
    assert_eq!(val, json!("hello Ada"));
    assert_eq!(ps.invocation_paths(&run).await, both);
    assert_eq!(
        ps.fixture
            .approvals()
            .list_for_run(&owner, &ws, &run)
            .await
            .unwrap(),
        [] as [crate::approval::ApprovalRequest; 0]
    );

    // Case 9: Owner, no declared policy, inner call coral.listProviders disabled -> tool_disabled, both.
    save_greet(None).await;
    ps.set_builtin_access("listProviders", ToolAccessState::Disabled)
        .await;
    let (run, val) = ps.run(&owner, CALL_GREET_CATCHING).await;
    assert_eq!(val, json!("tool_disabled"));
    assert_eq!(ps.invocation_paths(&run).await, both);

    // Case 10: Owner, Private Provider disabled (kill switch) -> provider_unavailable, NO invocations.
    ps.set_builtin_access("listProviders", ToolAccessState::Enabled)
        .await;
    let private_provider = ps.private_provider().await;
    ps.fixture
        .providers
        .disable_provider(
            &change(owner_user, 70, '7'),
            &ws,
            private_provider.id(),
            &IfMatch::any(),
        )
        .await
        .unwrap();
    let (run, val) = ps.run(&owner, CALL_GREET_CATCHING).await;
    assert_eq!(val, json!("provider_unavailable"));
    assert_eq!(ps.invocation_paths(&run).await, [] as [String; 0]);
}

// 1.15 (part 2): Policy resolution matrix — Owner demotion to Member (cases 7 & 8)
// and Agent declared approval_required approved by Owner (case 11).
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "verifies cases 7, 8, and 11 of the Private Tool policy matrix on one warm fixture"
)]
async fn private_tool_policy_matrix_demotion_and_agent_approval() {
    let ps = PrivateScope::new("user:pt-policy-demote").await;
    let owner = ps.owner.clone();
    let owner_user = ps.owner_user();
    let ws = ps.workspace_id.clone();
    let both = vec!["coral.listProviders", "coral.private.people.greet"];

    // Case 11: Agent, declared "approval_required" -> Owner approves it.
    ps.save_direct(
        &ps.agent,
        &ws,
        "people.greet",
        "Agent greet",
        GREET_CALLING_LIST_PROVIDERS,
        Some(ToolAccessState::ApprovalRequired),
    )
    .await;
    let agent_run = ps.start(&ps.agent, CALL_GREET_CATCHING).await;
    let req = assert_pending_approval_visible(&ps, &owner, &ps.agent, &agent_run).await;
    ps.fixture
        .approvals()
        .decide(
            &owner,
            &ws,
            &req.id,
            ApprovalDecision::Approve,
            None,
            &TraceId::parse(&"3".repeat(32)).unwrap(),
        )
        .await
        .unwrap();
    let val = final_value(&ps.terminal(&ps.agent, &agent_run).await);
    assert_eq!(val, json!("hello Ada"));
    assert_eq!(ps.invocation_paths(&agent_run).await, both);

    let second_owner = ps
        .fixture
        .workspace_user(
            &ws,
            &owner_user,
            "user:pt-second-owner",
            WorkspaceRole::Owner,
        )
        .await;

    // Case 7: Owner, no declared policy, Owner exact rule Disabled, then demoted to Member
    // -> Owner rule no longer governs a Member's Private Tool, falls back to Enabled.
    let tool = ps
        .save_direct(
            &owner,
            &ws,
            "people.greet",
            "Owner greet",
            GREET_CALLING_LIST_PROVIDERS,
            None,
        )
        .await;
    let target = ps.private_policy_target(&tool).await;
    ps.fixture
        .policies
        .set_access_state(
            &change(owner_user.clone(), 60, '6'),
            target,
            ToolAccessState::Disabled,
        )
        .await
        .unwrap();
    ps.fixture
        .workspaces
        .set_membership(
            &change(second_owner.clone(), 61, '6'),
            &ws,
            &owner_user,
            WorkspaceRole::Member,
        )
        .await
        .unwrap();
    let (run, val) = ps.run(&owner, CALL_GREET_CATCHING).await;
    assert_eq!(val, json!("hello Ada"));
    assert_eq!(ps.invocation_paths(&run).await, both);

    // Case 8: declared "approval_required", Owner exact rule Enabled, then demoted to Member
    // -> falls back to declared "approval_required", waits & succeeds after Approve.
    ps.fixture
        .workspaces
        .set_membership(
            &change(second_owner.clone(), 62, '6'),
            &ws,
            &owner_user,
            WorkspaceRole::Owner,
        )
        .await
        .unwrap();
    let tool = ps
        .save_direct(
            &owner,
            &ws,
            "people.greet",
            "Owner greet",
            GREET_CALLING_LIST_PROVIDERS,
            Some(ToolAccessState::ApprovalRequired),
        )
        .await;
    let target = ps.private_policy_target(&tool).await;
    ps.fixture
        .policies
        .set_access_state(
            &change(owner_user.clone(), 63, '6'),
            target,
            ToolAccessState::Enabled,
        )
        .await
        .unwrap();
    ps.fixture
        .workspaces
        .set_membership(
            &change(second_owner, 64, '6'),
            &ws,
            &owner_user,
            WorkspaceRole::Member,
        )
        .await
        .unwrap();
    let run = ps.start(&owner, CALL_GREET_CATCHING).await;
    let req = assert_pending_approval_visible(&ps, &owner, &owner, &run).await;
    ps.fixture
        .approvals()
        .decide(
            &owner,
            &ws,
            &req.id,
            ApprovalDecision::Approve,
            None,
            &TraceId::parse(&"4".repeat(32)).unwrap(),
        )
        .await
        .unwrap();
    let val = final_value(&ps.terminal(&owner, &run).await);
    assert_eq!(val, json!("hello Ada"));
    assert_eq!(ps.invocation_paths(&run).await, both);
}

// 1.16: Removal cleans up exact policy rules atomically.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "verifies disabled removal, rolled-back DB fault, and atomic rule cleanup on one warm fixture"
)]
async fn removal_cleans_up_exact_policy_rules_atomically() {
    let ps = PrivateScope::new("user:pt-cleanup").await;
    let owner = ps.owner.clone();
    let owner_user = ps.owner_user();
    let ws = ps.workspace_id.clone();

    let greet = ps
        .save_direct(
            &owner,
            &ws,
            "people.greet",
            "Greet",
            "export default function greet() { return 'hi'; }",
            None,
        )
        .await;
    let part = ps
        .save_direct(
            &owner,
            &ws,
            "people.part",
            "Part",
            "export default function part() { return 'bye'; }",
            None,
        )
        .await;

    let greet_target = ps.private_policy_target(&greet).await;
    let part_target = ps.private_policy_target(&part).await;
    for target in [&greet_target, &part_target] {
        ps.fixture
            .policies
            .set_access_state(
                &change(owner_user.clone(), 55, '5'),
                target.clone(),
                ToolAccessState::Disabled,
            )
            .await
            .unwrap();
    }

    let is_explicit_disabled = async |target: &ToolPolicyTarget| {
        let decision = ps
            .fixture
            .policies
            .decision(&owner_user, target)
            .await
            .unwrap();
        decision.is_explicit() && decision.access_state() == ToolAccessState::Disabled
    };

    let remove_program = "try {\n\
        return await coral.removeCustomTool({ path: 'people.greet' });\n\
    } catch (e) {\n\
        if (!(e instanceof coral.ToolError)) throw e;\n\
        return e.code;\n\
    }";

    // 1. Disabled removeCustomTool fails with tool_disabled and keeps both rules.
    ps.set_builtin_access("removeCustomTool", ToolAccessState::Disabled)
        .await;
    let (_, denied) = ps.run(&owner, remove_program).await;
    assert_eq!(denied, json!("tool_disabled"));
    assert!(is_explicit_disabled(&greet_target).await);
    assert!(is_explicit_disabled(&part_target).await);

    // 2. Database delete fault on tool_access_rules interrupts the Run and rolls back both Tool and rules.
    ps.set_builtin_access("removeCustomTool", ToolAccessState::Enabled)
        .await;
    ps.fixture
        .test_database
        .fail_deletes("tool_access_rules", true)
        .await
        .unwrap();
    let failed_run = ps.start(&owner, remove_program).await;
    let terminal = ps.terminal(&owner, &failed_run).await;
    assert!(
        matches!(
            terminal.terminal_outcome(),
            Some(RunTerminalOutcome::Interrupted)
        ),
        "expected Interrupted when tool_access_rules delete fails, got {terminal:?}"
    );
    ps.fixture
        .test_database
        .fail_deletes("tool_access_rules", false)
        .await
        .unwrap();
    assert!(
        ps.private_tools
            .get(
                &owner,
                &ws,
                &PrivateToolPath::parse("people.greet").unwrap()
            )
            .await
            .is_ok(),
        "Tool must remain intact after rolled-back delete"
    );
    assert!(is_explicit_disabled(&greet_target).await);
    assert!(is_explicit_disabled(&part_target).await);

    // 3. Once deletes succeed, removing people.greet deletes its exact rule and preserves people.part's rule.
    let (_, removed) = ps.run(&owner, remove_program).await;
    assert_eq!(
        removed.pointer("/data/call_path"),
        Some(&json!("coral.private.people.greet"))
    );
    let remaining_keys: Vec<(String,)> = ps
        .fixture
        .database
        .fetch_all(
            Query::select()
                .column(Alias::new("tool_key"))
                .from(Alias::new("tool_access_rules"))
                .and_where(Expr::col(Alias::new("workspace_id")).eq(ws.to_string()))
                .and_where(
                    Expr::col(Alias::new("provider_id")).eq(ps
                        .private_provider()
                        .await
                        .id()
                        .to_string()),
                )
                .to_owned(),
        )
        .await
        .unwrap();
    let remaining_keys: Vec<&str> = remaining_keys.iter().map(|(k,)| k.as_str()).collect();
    assert!(
        !remaining_keys.contains(&greet.id().tool_key().as_str()),
        "people.greet's exact rule must be removed: {remaining_keys:?}"
    );
    assert!(
        remaining_keys.contains(&part.id().tool_key().as_str()),
        "people.part's exact rule must remain intact: {remaining_keys:?}"
    );
    assert!(
        is_explicit_disabled(&part_target).await,
        "people.part's exact rule must remain intact via policy decision"
    );
}

// 1.17: Nested Private Tool calls — own policy, mid-body kill switch, and parent-child attribution.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "verifies nested tool policy, mid-body kill switch, and parent-child attribution on one warm fixture"
)]
async fn nested_private_tool_calls_own_policy_mid_body_kill_switch_and_parent_attribution() {
    let ps = PrivateScope::new("user:pt-nested").await;
    let owner = ps.owner.clone();
    let owner_user = ps.owner_user();
    let ws = ps.workspace_id.clone();

    ps.save_direct(
        &owner,
        &ws,
        "people.inner",
        "Inner tool",
        "export default function inner() { return 'inner'; }",
        Some(ToolAccessState::Disabled),
    )
    .await;
    ps.save_direct(
        &owner,
        &ws,
        "people.greet",
        "Outer tool",
        "export default async function greet() {\n\
            await coral.listProviders();\n\
            return await coral.private.people.inner();\n\
        }",
        None,
    )
    .await;

    let call_outer = "try {\n\
        return await coral.private.people.greet();\n\
    } catch (e) {\n\
        if (!(e instanceof coral.ToolError)) throw e;\n\
        return e.code;\n\
    }";

    // Case 1: people.inner declared "disabled" -> tool_disabled, 3 invocations, both children parented to greet.
    let (run1, val1) = ps.run(&owner, call_outer).await;
    assert_eq!(val1, json!("tool_disabled"));
    assert_eq!(
        ps.invocation_paths(&run1).await,
        vec![
            "coral.listProviders",
            "coral.private.people.greet",
            "coral.private.people.inner",
        ]
    );
    let rows1 = ps.fixture.invocation_rows(&ws, &run1).await;
    let greet_id1 = rows1
        .iter()
        .find(|r| r.call_path == "coral.private.people.greet")
        .unwrap()
        .id
        .clone();
    for child_path in ["coral.listProviders", "coral.private.people.inner"] {
        let child = rows1.iter().find(|r| r.call_path == child_path).unwrap();
        assert_eq!(
            child.parent_id.as_ref(),
            Some(&greet_id1),
            "{child_path} must have parent_id == greet_id"
        );
    }

    // Case 2: people.inner declared "enabled", coral.listProviders requires approval;
    // while waiting on listProviders's approval, Owner disables Private Provider, then approves listProviders
    // -> people.inner refused with provider_unavailable; recorded invocations are [listProviders, greet] with parent_id == greet_id.
    ps.save_direct(
        &owner,
        &ws,
        "people.inner",
        "Inner tool",
        "export default function inner() { return 'inner'; }",
        Some(ToolAccessState::Enabled),
    )
    .await;
    ps.set_builtin_access("listProviders", ToolAccessState::ApprovalRequired)
        .await;

    let run2 = ps.start(&owner, call_outer).await;
    let req = wait_for_approval(&ps.fixture.approvals(), &owner, &ws, &run2).await;
    let private_provider = ps.private_provider().await;
    ps.fixture
        .providers
        .disable_provider(
            &change(owner_user, 80, '8'),
            &ws,
            private_provider.id(),
            &IfMatch::any(),
        )
        .await
        .unwrap();
    ps.fixture
        .approvals()
        .decide(
            &owner,
            &ws,
            &req.id,
            ApprovalDecision::Approve,
            None,
            &TraceId::parse(&"9".repeat(32)).unwrap(),
        )
        .await
        .unwrap();
    let val2 = final_value(&ps.terminal(&owner, &run2).await);
    assert_eq!(val2, json!("provider_unavailable"));
    assert_eq!(
        ps.invocation_paths(&run2).await,
        vec!["coral.listProviders", "coral.private.people.greet"]
    );
    let rows2 = ps.fixture.invocation_rows(&ws, &run2).await;
    let greet_id2 = rows2
        .iter()
        .find(|r| r.call_path == "coral.private.people.greet")
        .unwrap()
        .id
        .clone();
    let list_row = rows2
        .iter()
        .find(|r| r.call_path == "coral.listProviders")
        .unwrap();
    assert_eq!(list_row.parent_id.as_ref(), Some(&greet_id2));
}
