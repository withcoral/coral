//! `.github/workflows/ci.yml` and `.github/workflows/reel.yml` pin external
//! actions by commit SHA, run the Reel harness self-check once per CI run, and
//! gate post-`Required` Staging image publishing on green `main` pushes.

#![allow(
    missing_docs,
    reason = "The test names describe the workflow invariants they protect."
)]
#![allow(
    unused_crate_dependencies,
    reason = "Cargo compiles each integration test as a separate crate with the package dependencies."
)]

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

use serde_yaml::{Mapping, Value};

fn read_workflow(relative_path: &str) -> Mapping {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join(relative_path);
    let text =
        fs::read_to_string(&path).unwrap_or_else(|err| panic!("read {}: {err}", path.display()));
    serde_yaml::from_str(&text).unwrap_or_else(|err| panic!("parse {}: {err}", path.display()))
}

fn read_ci_workflow() -> Mapping {
    read_workflow(".github/workflows/ci.yml")
}

fn mapping<'a>(map: &'a Mapping, key: &str) -> &'a Mapping {
    map.get(key)
        .unwrap_or_else(|| panic!("missing mapping key `{key}`"))
        .as_mapping()
        .unwrap_or_else(|| panic!("`{key}` is not a mapping"))
}

fn sequence<'a>(map: &'a Mapping, key: &str) -> &'a [Value] {
    map.get(key)
        .unwrap_or_else(|| panic!("missing sequence key `{key}`"))
        .as_sequence()
        .unwrap_or_else(|| panic!("`{key}` is not a sequence"))
}

fn str_field<'a>(map: &'a Mapping, key: &str) -> &'a str {
    map.get(key)
        .unwrap_or_else(|| panic!("missing string key `{key}`"))
        .as_str()
        .unwrap_or_else(|| panic!("`{key}` is not a string"))
}

fn assert_no_release_build_env(container: &Mapping, scope: &str) {
    if let Some(env_map) = container.get("env").and_then(Value::as_mapping) {
        assert!(
            !env_map.contains_key("CORAL_RELEASE_BUILD"),
            "{scope} must leave CORAL_RELEASE_BUILD unset"
        );
    }
}

fn needs_set(job: &Mapping) -> BTreeSet<String> {
    let value = job.get("needs").expect("job declares `needs`");
    if let Some(single) = value.as_str() {
        return BTreeSet::from([single.to_owned()]);
    }
    value
        .as_sequence()
        .expect("`needs` is a string or sequence")
        .iter()
        .map(|item| item.as_str().expect("`needs` entry is a string").to_owned())
        .collect()
}

fn find_step_using<'a>(steps: &'a [Value], action_prefix: &str) -> &'a Mapping {
    steps
        .iter()
        .filter_map(Value::as_mapping)
        .find(|step| {
            step.get("uses")
                .and_then(Value::as_str)
                .is_some_and(|uses| uses.starts_with(action_prefix))
        })
        .unwrap_or_else(|| panic!("missing step using `{action_prefix}`"))
}

#[test]
fn changes_filters_images_on_push_without_skipping_other_main_gates() {
    let workflow = read_ci_workflow();
    let jobs = mapping(&workflow, "jobs");
    let changes = mapping(jobs, "changes");
    let outputs = mapping(changes, "outputs");
    assert_eq!(
        str_field(outputs, "images"),
        "${{ steps.filter.outputs.images }}"
    );
    for pr_only_gate in ["code", "rust", "desktop-app", "helm-install"] {
        let expr = str_field(outputs, pr_only_gate);
        assert!(
            expr.contains("github.event_name == 'pull_request'"),
            "`changes.outputs.{pr_only_gate}` (`{expr}`) must stay scoped to pull_request so main pushes still run every existing CI gate"
        );
    }

    let steps = sequence(changes, "steps");
    let checkout = find_step_using(steps, "actions/checkout@");
    let checkout_with = mapping(checkout, "with");
    assert_eq!(
        checkout_with
            .get("persist-credentials")
            .and_then(Value::as_bool),
        Some(false),
        "changes checkout must not persist credentials"
    );
    assert_eq!(
        str_field(checkout_with, "fetch-depth"),
        "${{ github.event_name == 'pull_request' && 1 || 0 }}",
        "changes checkout must fetch full history (0) on push without falling through on falsy 0"
    );

    let filter = steps
        .iter()
        .filter_map(Value::as_mapping)
        .find(|step| step.get("id").and_then(Value::as_str) == Some("filter"))
        .expect("changes job defines the `filter` step");
    assert!(
        !filter.contains_key("if"),
        "changes `filter` step must run on push as well as pull_request so docs-only main merges output images == 'false'"
    );
}

#[test]
fn publish_staging_is_gated_after_required_with_least_privilege() {
    let workflow = read_ci_workflow();

    let top_permissions = mapping(&workflow, "permissions");
    assert_eq!(top_permissions.len(), 1);
    assert_eq!(str_field(top_permissions, "contents"), "read");
    assert_no_release_build_env(&workflow, "ci.yml workflow env");

    let jobs = mapping(&workflow, "jobs");
    let required = mapping(jobs, "required");
    assert!(
        !needs_set(required).contains("publish-staging"),
        "`Required` must remain independent of `publish-staging`"
    );

    let publish = mapping(jobs, "publish-staging");
    assert_eq!(
        needs_set(publish),
        BTreeSet::from(["changes", "build-staging", "images", "required"].map(str::to_owned))
    );

    assert_eq!(
        str_field(publish, "if"),
        "${{ !cancelled() && github.repository == 'withcoral/coral' && github.event_name == 'push' && github.ref == 'refs/heads/main' && needs.required.result == 'success' && needs.images.result == 'success' && needs.build-staging.result == 'success' && needs.changes.outputs.images != 'false' }}"
    );

    let job_permissions = mapping(publish, "permissions");
    assert_eq!(job_permissions.len(), 3);
    assert_eq!(str_field(job_permissions, "contents"), "read");
    assert_eq!(str_field(job_permissions, "packages"), "write");
    assert_eq!(str_field(job_permissions, "id-token"), "write");
}

#[test]
fn staging_build_reuses_image_cache_and_promotion_never_rebuilds() {
    let workflow = read_ci_workflow();
    let jobs = mapping(&workflow, "jobs");
    let publish = mapping(jobs, "publish-staging");
    let steps = sequence(publish, "steps");

    let checkout = find_step_using(steps, "actions/checkout@");
    assert_eq!(
        mapping(checkout, "with")
            .get("persist-credentials")
            .and_then(Value::as_bool),
        Some(false),
        "publish-staging checkout must not persist credentials"
    );

    let build = mapping(jobs, "build-staging");
    assert_eq!(
        str_field(build, "if"),
        "${{ github.repository == 'withcoral/coral' && github.event_name == 'push' && github.ref == 'refs/heads/main' && needs.changes.outputs.images == 'true' }}"
    );
    let permissions = mapping(build, "permissions");
    assert_eq!(permissions.len(), 2);
    assert_eq!(str_field(permissions, "contents"), "read");
    assert_eq!(str_field(permissions, "packages"), "write");
    let build_steps = sequence(build, "steps");
    assert_no_release_build_env(build, "build-staging job env");
    for step in build_steps.iter().filter_map(Value::as_mapping) {
        assert_no_release_build_env(step, "build-staging step env");
    }
    let builder = find_step_using(build_steps, "useblacksmith/setup-docker-builder@");
    assert_eq!(str_field(mapping(builder, "with"), "cache-key"), "images");

    let images = mapping(jobs, "images");
    assert!(
        !images.contains_key("permissions"),
        "PR image tests inherit only contents: read"
    );
    let _archive = find_step_using(build_steps, "./.github/actions/save-install-images");
    let download = find_step_using(sequence(images, "steps"), "actions/download-artifact@");
    assert_eq!(
        str_field(mapping(download, "with"), "name"),
        "helm-install-images"
    );
    for step in steps.iter().filter_map(Value::as_mapping) {
        let action = step.get("uses").and_then(Value::as_str).unwrap_or_default();
        assert!(!action.starts_with("useblacksmith/setup-docker-builder@"));
    }
    let login = find_step_using(steps, "docker/login-action@");
    assert_eq!(str_field(mapping(login, "with"), "registry"), "ghcr.io");

    let _cosign = find_step_using(steps, "sigstore/cosign-installer@");

    let app_token = find_step_using(steps, "actions/create-github-app-token@");
    assert!(
        str_field(app_token, "if").contains("vars.CORAL_CLOUD_DISPATCH_APP_ID != ''"),
        "GitHub App token step must skip when CORAL_CLOUD_DISPATCH_APP_ID is unset"
    );
    let token_with = mapping(app_token, "with");
    assert_eq!(str_field(token_with, "owner"), "withcoral");
    assert_eq!(str_field(token_with, "repositories"), "coral-cloud");
    assert_eq!(str_field(token_with, "permission-actions"), "write");

    assert_no_release_build_env(publish, "publish-staging job env");
    for step in steps.iter().filter_map(Value::as_mapping) {
        assert_no_release_build_env(step, "publish-staging step env");
    }

    // Whitelist the one promotion command. A direct Docker build, a build
    // helper or an extra command in the same run step must all fail here.
    let commands = steps
        .iter()
        .filter_map(Value::as_mapping)
        .filter_map(|step| step.get("run").and_then(Value::as_str))
        .collect::<Vec<_>>();
    assert_eq!(commands, [r#"scripts/publish-staging.sh "$COMMIT_SHA""#]);
}

#[test]
fn helm_rehearsals_run_on_pr_images_when_the_staging_build_is_skipped() {
    let ci = read_ci_workflow();
    let jobs = mapping(&ci, "jobs");
    let required = needs_set(mapping(jobs, "required"));
    for name in ["reel-helm-install", "reel-helm-upgrade"] {
        let job = mapping(jobs, name);
        assert!(required.contains(name));
        let guard = str_field(job, "if");
        assert!(
            guard.contains("!cancelled()") && guard.contains("needs.images.result == 'success'"),
            "{name} must check the image result explicitly because build-staging skips PRs"
        );
    }
}

#[test]
fn reel_self_check_defaults_off_and_runs_once_in_ci() {
    let reel = read_workflow(".github/workflows/reel.yml");
    let reel_on = mapping(&reel, "on");
    for trigger in ["workflow_call", "workflow_dispatch"] {
        let inputs = mapping(mapping(reel_on, trigger), "inputs");
        let self_check = mapping(inputs, "self-check");
        assert_eq!(str_field(self_check, "type"), "boolean");
        assert_eq!(
            self_check.get("default").and_then(Value::as_bool),
            Some(false),
            "`reel.yml` `{trigger}.inputs.self-check` must default to false"
        );
    }

    let reel_steps = sequence(mapping(mapping(&reel, "jobs"), "reel"), "steps");
    let record_step = reel_steps
        .iter()
        .filter_map(Value::as_mapping)
        .find(|step| step.get("name").and_then(Value::as_str) == Some("Record the suite"))
        .expect("reel.yml defines `Record the suite` step");
    assert_eq!(
        str_field(mapping(record_step, "env"), "REEL_SELF_CHECK"),
        "${{ inputs.self-check && inputs.suite != 'helm-install' && '1' || '0' }}"
    );

    let ci = read_ci_workflow();
    let jobs = mapping(&ci, "jobs");
    let mut reel_job_count = 0usize;
    let mut self_checked = BTreeSet::new();
    for (job_key, job_val) in jobs {
        let job_name = job_key.as_str().expect("job key is a string");
        let job_map = job_val.as_mapping().expect("job definition is a mapping");
        if job_map.get("uses").and_then(Value::as_str) != Some("./.github/workflows/reel.yml") {
            continue;
        }
        reel_job_count += 1;
        if let Some(with_map) = job_map.get("with").and_then(Value::as_mapping)
            && let Some(flag) = with_map.get("self-check")
        {
            assert_eq!(
                flag.as_bool(),
                Some(true),
                "`{job_name}` sets `self-check` to a non-boolean or redundant value"
            );
            self_checked.insert(job_name.to_owned());
        }
    }
    assert!(
        reel_job_count >= 4,
        "expected ci.yml to invoke reel.yml across the Reel suites, found {reel_job_count}"
    );
    assert_eq!(
        self_checked,
        BTreeSet::from(["reel-local-mode".to_owned()]),
        "ci.yml must enable the Reel harness self-check once per run on `reel-local-mode`"
    );
}

#[test]
fn every_external_action_in_ci_is_pinned_to_a_commit_sha() {
    for workflow_path in [".github/workflows/ci.yml", ".github/workflows/reel.yml"] {
        let workflow = read_workflow(workflow_path);
        let jobs = mapping(&workflow, "jobs");

        for (job_key, job_val) in jobs {
            let job_name = job_key.as_str().unwrap_or("<non-string>");
            let scope = format!("{workflow_path} job `{job_name}`");
            let Some(job_map) = job_val.as_mapping() else {
                continue;
            };
            if let Some(uses) = job_map.get("uses").and_then(Value::as_str) {
                assert_pinned_or_local(&scope, uses);
            }
            if let Some(job_steps) = job_map.get("steps").and_then(Value::as_sequence) {
                for step in job_steps.iter().filter_map(Value::as_mapping) {
                    if let Some(uses) = step.get("uses").and_then(Value::as_str) {
                        assert_pinned_or_local(&scope, uses);
                    }
                }
            }
        }
    }
}

fn assert_pinned_or_local(scope: &str, uses: &str) {
    if uses.starts_with("./") {
        return;
    }
    let Some((_, reference)) = uses.split_once('@') else {
        panic!("{scope} uses `{uses}` without `@<commit-sha>`");
    };
    assert!(
        reference.len() == 40 && reference.bytes().all(|b| b.is_ascii_hexdigit()),
        "{scope} uses `{uses}`, which is not pinned to a 40-char commit SHA"
    );
}
