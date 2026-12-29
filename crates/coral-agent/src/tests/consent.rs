//! A Workspace uses the Organization's model while its Owner's consent stands,
//! over the real factory, settings and rules.

use coral_administration::{ProviderWorkflow, SubAgentModelWorkflow};
use coral_agent_model::{
    AgentModel, ApiKeyChange, EnteredSettings, ModelProtocol, TestFailure, TestKey,
};
use coral_policy::{ToolAccessState, ToolPolicyModule, ToolPolicyTarget};
use coral_search::SearchIndex;

use super::*;

const KEY: &str = "model-key";

/// The settings and the rules of the lead's Workspace. The lead is the
/// Organization's Owner and the Workspace's.
struct Settings {
    models: SubAgentModelWorkflow,
    policies: ToolPolicyModule,
    providers: ProviderModule,
}

impl Lead {
    /// Wires the factory's Tools into the lead's Runs, in a Workspace that has
    /// its Built-in Provider. No model is set.
    async fn settings(&self) -> (Settings, Arc<dyn SubAgentTools>) {
        let (database, workspaces) = (self.database.clone(), self.workspaces.clone());
        let providers = ProviderModule::with_running_catalog(POLICY, database.clone(), workspaces)
            .with_sub_agent_catalog(coral_catalog::BuiltinCatalog::with_sub_agent().unwrap());
        let installed = providers.install_missing_coral_defined(NOON).await.unwrap();
        assert!(
            installed
                .into_iter()
                .all(|one| one.into_installed().is_ok())
        );
        let workflow =
            ProviderWorkflow::new(providers.clone(), SearchIndex::inert(database.clone()));
        let settings = Settings {
            models: SubAgentModelWorkflow::new(self.agent_models.clone(), workflow),
            policies: ToolPolicyModule::new(database, self.workspaces.clone()),
            providers,
        };
        let tools = SubAgentFactory.build(self.dependencies()).unwrap();
        self.modules.runs.set_sub_agent_tools(tools.clone());
        (settings, tools)
    }

    fn user(&self) -> AuthenticatedUser {
        self.actor.authenticated_user().unwrap().clone()
    }

    fn entered(&self) -> EnteredSettings {
        EnteredSettings {
            protocol: ModelProtocol::ChatCompletions,
            base_url: self.base_url(),
            model: MODEL.to_owned(),
            context_window: None,
            request_args_json: r#"{"reasoning_effort": "high"}"#.to_owned(),
        }
    }

    async fn set_model(&self, settings: &Settings) -> AgentModel {
        let (context, entered) = (change(self.user(), 2, '2'), self.entered());
        let key = coral_credentials::Secret::new(KEY.to_owned()).unwrap();
        settings
            .models
            .set(&context, &entered, Some(key))
            .await
            .unwrap()
    }

    async fn turn_on(&self, settings: &Settings, model: &AgentModel) {
        let (context, on) = (change(self.user(), 3, '3'), ToolAccessState::Enabled);
        let policies = &settings.policies;
        let turned_on = policies.turn_on_sub_agent(&context, &self.workspace_id, model.id(), on);
        turned_on.await.unwrap();
    }

    async fn turn_off(&self, settings: &Settings) {
        let user = self.user();
        let builtin = settings
            .providers
            .builtin_provider(&self.workspace_id)
            .await
            .unwrap()
            .unwrap();
        let agent = coral_catalog::ToolKey::parse("agent").unwrap();
        let agent = ToolPolicyTarget::new(self.workspace_id.clone(), builtin, agent);
        let off = ToolAccessState::Disabled;
        let context = change(user, 4, '4');
        let set = settings.policies.set_access_state(&context, agent, off);
        set.await.unwrap();
    }
}

async fn start(lead: &Lead, tools: &dyn SubAgentTools) -> Result<Value, ToolCallError> {
    let task_id = lead.task().await;
    let agent = json!({"task_id": task_id.as_str(), "message": MESSAGE, "wait_ms": 30_000});
    call(tools, &lead.caller(), "agent", agent).await
}

// Catches: a Turn that starts with no model, or in a Workspace whose Owner did not turn the Tool
// on, and one that does not send what the Organization Owner set.
#[tokio::test]
async fn a_turn_starts_only_where_the_owner_turned_the_tool_on_and_sends_what_was_set() {
    let lead = Lead::new().await;
    lead.model_answers(reply("Twelve.")).await;
    let (settings, tools) = lead.settings().await;

    let refused = refusal(start(&lead, &*tools).await);
    assert!(refused.contains("the agent has no model"), "{refused}");
    let model = lead.set_model(&settings).await;
    let refused = refusal(start(&lead, &*tools).await);
    assert!(
        refused.contains("turned off in this workspace"),
        "{refused}"
    );
    assert!(lead.model.received_requests().await.unwrap().is_empty());

    lead.turn_on(&settings, &model).await;
    let answered = result(start(&lead, &*tools).await);
    let answered = if field(&answered, "state") == "running" {
        let wait = json!({"sub_agent_id": field(&answered, "sub_agent_id"), "wait_ms": 30_000});
        result(call(&*tools, &lead.caller(), "agent", wait).await)
    } else {
        answered
    };
    assert_eq!(
        answered.get("answer"),
        Some(&json!("Twelve.")),
        "{answered}"
    );
    let [request] = &lead.model.received_requests().await.unwrap()[..] else {
        panic!("one request");
    };
    let key = request.headers.get("authorization").unwrap();
    assert_eq!(key, &format!("Bearer {KEY}"));
    let body: Value = request.body_json().unwrap();
    assert_eq!(body.get("model"), Some(&json!(MODEL)));
    assert_eq!(body.get("reasoning_effort"), Some(&json!("high")));
}

// Catches: a model that could not be read counted as an Owner's withdrawal, or the reverse, and a
// refusal that reads to the caller as a mistake of its own.
#[test]
fn a_refused_model_is_unavailable_to_the_caller_and_keeps_its_own_code() {
    use crate::sub_agents::{Error, TurnFailure};
    use crate::telemetry::TurnEnd;

    for (refusal, expected) in [
        (ModelRefusal::NotSet, "model_withdrawn"),
        (ModelRefusal::TurnedOff, "model_withdrawn"),
        (ModelRefusal::Changed, "model_withdrawn"),
        (ModelRefusal::Unreadable("database"), "model_unreadable"),
    ] {
        let called = SubAgentError::from(Error::Model(refusal));
        assert!(
            matches!(called, SubAgentError::Unavailable(text) if text == refusal.text()),
            "{refusal:?}"
        );
        let ended = TurnEnd::of(&Err(TurnFailure::Withdrawn(refusal)));
        assert!(
            matches!(ended, TurnEnd::Failed(code) if code == expected),
            "{ended:?}"
        );
    }
}

// Catches: a Turn that a change of anything but the base URL stops.
#[tokio::test]
async fn a_change_of_the_model_name_or_args_lets_a_running_turn_finish() {
    let lead = Lead::new().await;
    let (settings, tools) = lead.settings().await;
    let nothing = tool_calls(&[tool_call("call_1", "nothing", &json!({}))]);
    let (arrived, release) = lead.hold_first_reply(nothing).await;
    lead.model_answers(reply("Twelve.")).await;
    let model = lead.set_model(&settings).await;
    lead.turn_on(&settings, &model).await;
    let task_id = lead.task().await;
    let agent = json!({"task_id": task_id.as_str(), "message": MESSAGE});
    let started = result(call(&*tools, &lead.caller(), "agent", agent).await);
    arrived.await.unwrap();

    let context = change(lead.user(), 5, '5');
    let if_match = IfMatch::parse(&model.etag().to_string()).unwrap();
    let entered = EnteredSettings {
        model: "another".to_owned(),
        request_args_json: String::new(),
        ..lead.entered()
    };
    let clear = ApiKeyChange::Clear;
    settings
        .models
        .change(&context, &if_match, &entered, clear)
        .await
        .unwrap();
    release.send(()).unwrap();

    let wait = json!({"sub_agent_id": field(&started, "sub_agent_id"), "wait_ms": 30_000});
    let waited = result(call(&*tools, &lead.caller(), "agent", wait).await);
    assert_eq!(waited.get("answer"), Some(&json!("Twelve.")), "{waited}");
}

// Catches: a test that reads as answered when the model did not answer, one that sends Workspace
// data or a stored key to another base URL, and one that someone else can send.
#[tokio::test]
async fn a_test_says_how_the_model_answered_and_keeps_a_stored_key_to_its_base_url() {
    let lead = Lead::new().await;
    let (settings, _tools) = lead.settings().await;
    lead.set_model(&settings).await;
    let user = lead.user();
    let test = async |entered: &EnteredSettings, key| {
        let tested = settings.models.test(&user, entered, key).await;
        tested.unwrap()
    };
    let refused = |status| ResponseTemplate::new(status).set_body_json(json!({"error": "no"}));
    for (answer, expected) in [
        (reply("ready"), Ok(())),
        (refused(401), Err(TestFailure::Refused(401))),
        (refused(503), Err(TestFailure::Refused(503))),
        (
            ResponseTemplate::new(200).set_body_string("<html>"),
            Err(TestFailure::Unreadable),
        ),
    ] {
        lead.model.reset().await;
        lead.model_answers(answer).await;
        assert_eq!(test(&lead.entered(), TestKey::Stored).await, expected);
        let [request] = &lead.model.received_requests().await.unwrap()[..] else {
            panic!("a test sends one request, and does not retry");
        };
        let key = request.headers.get("authorization").unwrap();
        assert_eq!(key, &format!("Bearer {KEY}"));
        let body: Value = request.body_json().unwrap();
        assert_eq!(body.get("reasoning_effort"), Some(&json!("high")));
        let workspace = lead.workspace_id.to_string();
        assert!(!body.to_string().contains(&workspace), "{body}");
    }

    // Another base URL, the one the model would move to, is sent no stored key.
    let other = MockServer::start().await;
    Mock::given(any())
        .respond_with(reply("ready"))
        .mount(&other)
        .await;
    let moved = EnteredSettings {
        base_url: format!("{}/v1", other.uri()),
        ..lead.entered()
    };
    let entered = coral_credentials::Secret::new("entered".to_owned()).unwrap();
    for (key, sent) in [
        (TestKey::Stored, None),
        (TestKey::Absent, None),
        (TestKey::Entered(entered), Some("Bearer entered")),
    ] {
        other.reset().await;
        Mock::given(any())
            .respond_with(reply("ready"))
            .mount(&other)
            .await;
        assert_eq!(test(&moved, key).await, Ok(()));
        let [request] = &other.received_requests().await.unwrap()[..] else {
            panic!("one request");
        };
        let authorization = request.headers.get("authorization");
        assert_eq!(authorization.map(|key| key.to_str().unwrap()), sent);
    }

    let gone = EnteredSettings {
        base_url: "http://127.0.0.1:9/v1".to_owned(),
        ..lead.entered()
    };
    assert_eq!(
        test(&gone, TestKey::Absent).await,
        Err(TestFailure::Unreachable)
    );

    let member = provision_user(lead.database.clone(), "member", OrganizationRole::Member).await;
    lead.model.reset().await;
    let denied = settings
        .models
        .test(&member, &lead.entered(), TestKey::Stored)
        .await;
    let permission = coral_agent_model::Error::PermissionDenied;
    assert!(
        matches!(&denied, Err(error) if error.code() == permission.code()),
        "{denied:?}"
    );
    assert!(lead.model.received_requests().await.unwrap().is_empty());
}

// Catches: a running Turn continuing to execute tool calls or call the model
// after its Workspace turns off the Sub-agent, moves the model base URL, or
// removes the model, or leaving its started Run running after withdrawal.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "verifies all three model-consent withdrawal actions against a shared Lead"
)]
async fn a_running_turn_stops_once_its_workspace_may_no_longer_use_the_model() {
    #[derive(Clone, Copy, Debug)]
    enum Withdrawal {
        TurnedOff,
        Moved,
        Removed,
    }

    let lead = Lead::new().await;
    let (settings, tools) = lead.settings().await;
    let caller = lead.caller();
    let mut current_model = lead.set_model(&settings).await;

    for (withdrawal, expected_phrase) in [
        (Withdrawal::TurnedOff, "turned off in this workspace"),
        (Withdrawal::Moved, "moved or removed"),
        (Withdrawal::Removed, "moved or removed"),
    ] {
        if matches!(withdrawal, Withdrawal::Removed) {
            let context = change(lead.user(), 6, '6');
            let if_match = IfMatch::parse(&current_model.etag().to_string()).unwrap();
            current_model = settings
                .models
                .change(&context, &if_match, &lead.entered(), ApiKeyChange::Keep)
                .await
                .unwrap();
        }
        lead.turn_on(&settings, &current_model).await;
        lead.model.reset().await;

        let task_id = lead.task().await;
        let first_exec = tool_call(
            "call_1",
            "exec",
            &json!({
                "task_id": task_id.as_str(),
                "intent": "Loop",
                "program": "while (true) {}",
                "wait_ms": 0,
            }),
        );
        let second_exec = tool_call(
            "call_2",
            "exec",
            &json!({
                "task_id": task_id.as_str(),
                "intent": "Second",
                "program": "return 1;",
                "wait_ms": 0,
            }),
        );
        Mock::given(any())
            .respond_with(tool_calls(&[first_exec]))
            .up_to_n_times(1)
            .mount(&lead.model)
            .await;
        let (arrived, release) = lead.hold_first_reply(tool_calls(&[second_exec])).await;
        lead.model_answers(reply("Should not be called.")).await;

        let started = result(
            call(
                &*tools,
                &caller,
                "agent",
                json!({"task_id": task_id.as_str(), "message": MESSAGE}),
            )
            .await,
        );
        let sub_agent_id = field(&started, "sub_agent_id").as_str().unwrap().to_owned();
        arrived.await.unwrap();

        match withdrawal {
            Withdrawal::TurnedOff => {
                lead.turn_off(&settings).await;
            }
            Withdrawal::Moved => {
                let context = change(lead.user(), 5, '5');
                let if_match = IfMatch::parse(&current_model.etag().to_string()).unwrap();
                let moved = EnteredSettings {
                    base_url: "https://b.example/v1".to_owned(),
                    ..lead.entered()
                };
                current_model = settings
                    .models
                    .change(&context, &if_match, &moved, ApiKeyChange::Keep)
                    .await
                    .unwrap();
            }
            Withdrawal::Removed => {
                let context = change(lead.user(), 7, '7');
                let if_match = IfMatch::parse(&current_model.etag().to_string()).unwrap();
                settings.models.remove(&context, &if_match).await.unwrap();
            }
        }
        release.send(()).unwrap();

        let waited = result(
            call(
                &*tools,
                &caller,
                "agent",
                json!({"sub_agent_id": &sub_agent_id, "wait_ms": 30_000}),
            )
            .await,
        );
        assert_eq!(
            field(&waited, "state"),
            "failed",
            "{withdrawal:?}: {waited}"
        );
        let failure = field(&waited, "failure").as_str().unwrap();
        assert!(
            failure.contains(expected_phrase),
            "{withdrawal:?}: expected `{expected_phrase}` in `{failure}`"
        );
        assert_eq!(
            lead.model.received_requests().await.unwrap().len(),
            2,
            "{withdrawal:?}: must not call model a 3rd time"
        );
        let steps = field(&waited, "steps").as_array().unwrap();
        let started_flags: Vec<bool> = steps
            .iter()
            .map(|step| step.get("run_id").is_some_and(|id| !id.is_null()))
            .collect();
        assert_eq!(
            started_flags,
            [true, false],
            "{withdrawal:?}: first Run started; second reply's call must not start a Run: {waited}"
        );
        let first_run = field(steps.first().unwrap(), "run_id");
        let run = result(
            call(
                &*tools,
                &caller,
                "wait",
                json!({"run_id": first_run, "wait_ms": 30_000}),
            )
            .await,
        );
        assert_eq!(
            field(&run, "state"),
            "canceled",
            "{withdrawal:?}: first Run must be canceled: {run}"
        );
    }
}
