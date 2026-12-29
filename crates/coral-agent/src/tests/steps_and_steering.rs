use std::sync::{Mutex, mpsc};
use std::time::Instant;

use coral_catalog::{OpenApiDocument, ToolKey};
use coral_policy::{ToolAccessState, ToolPolicyModule, ToolPolicyTarget};
use coral_provider::CredentialRoute;
use coral_run::RunId;
use tokio::sync::oneshot;
use wiremock::{Request, Respond};

use super::*;

/// The lead's reply to a Sub-agent.
const REPLY: &str = "Count only the paid invoices.";

impl Lead {
    /// Starts a Sub-agent in a new Task and returns its first page.
    async fn agent(&self, tools: &dyn SubAgentTools) -> Value {
        let agent = json!({"goal": "Count the invoices", "message": MESSAGE});
        result(call(tools, &self.caller(), "agent", agent).await)
    }

    /// Starts the lead's own Run of `program` in `task_id`, and returns its
    /// `run_id` once it ends or waits for a person.
    async fn exec(&self, tools: &dyn SubAgentTools, task_id: &Value, program: &str) -> Value {
        let exec = json!({"task_id": task_id, "intent": "Check", "program": program});
        let started = result(call(tools, &self.caller(), "exec", exec).await);
        field(&started, "run_id").clone()
    }

    /// Writes into the Sub-agent's running Turn an `exec` call with `intent`
    /// and its result naming `run_id`, as the Turn writes them.
    pub(super) async fn exec_step(&self, sub_agent_id: &Value, intent: &str, run_id: &Value) {
        let exec = tool_call("call_exec", "exec", &json!({"intent": intent}));
        let started = json!({"run_id": run_id, "state": "running"}).to_string();
        let run_id = RunId::parse(run_id.as_str().unwrap()).ok();
        self.step(sub_agent_id, exec, started, run_id).await;
    }

    /// Writes into the Sub-agent's running Turn the tool call `call`, its
    /// `result` and the Run it started, as the Turn writes them.
    async fn step(&self, sub_agent_id: &Value, call: ToolCall, result: String, run: Option<RunId>) {
        let (database, workspace_id, actor) = (&*self.database, &self.workspace_id, &self.actor);
        let sub_agent_id = sub_agent_id.as_str().unwrap();
        let turn = self
            .sub_agents()
            .turn(actor, workspace_id, sub_agent_id)
            .await;
        let task_id = repository::task_id(database, workspace_id, sub_agent_id).await;
        let task_id = task_id.unwrap().unwrap();
        let task = self.modules.tasks.get(actor, workspace_id, &task_id).await;
        let turn = RunningTurn {
            trace: TurnTrace::begin(
                sub_agent_id,
                actor,
                workspace_id,
                task.unwrap().telemetry_id(),
            ),
            id: turn.unwrap().id,
            sub_agent_id: sub_agent_id.to_owned(),
            model: FixedModel::new(model_client(&self.model)).0,
            caller: Caller {
                principal: actor.clone(),
                workspace_id: workspace_id.clone(),
                task_id,
                sub_agent: coral_task::SubAgentOrigin::new(sub_agent_id, std::num::NonZeroU32::MIN)
                    .unwrap(),
                started_runs: Mutex::default(),
            },
        };
        let results = Message::tool_results(vec![call.result(result, false, run)]);
        let call = Message {
            role: Role::Assistant,
            content: vec![Block::ToolUse(call)],
        };
        let position = repository::next_position(database, workspace_id, sub_agent_id);
        let position = position.await.unwrap();
        let mut transaction = self.database.begin().await.unwrap();
        for (offset, message) in [call, results].iter().enumerate() {
            let position = position + i64::try_from(offset).unwrap();
            let inserted =
                repository::insert_message(&mut transaction, &turn, position, message, None);
            inserted.await.unwrap();
        }
        transaction.commit().await.unwrap();
    }

    /// Publishes a Provider whose `getForecast` waits for the caller's
    /// approval.
    async fn forecast_needs_approval(&self) {
        let user = self.actor.authenticated_user().unwrap();
        let providers = ProviderModule::with_running_catalog(
            POLICY,
            self.database.clone(),
            self.workspaces.clone(),
        );
        let get = json!({"operationId": "getForecast", "responses": {"200": {"description": "Forecast"}}});
        let document = json!({
            "openapi": "3.1.0",
            "info": {"title": "Weather", "version": "1"},
            "servers": [{"url": self.model.uri()}],
            "security": [],
            "paths": {"/forecast": {"get": get}},
        });
        let document = OpenApiDocument::parse(&document.to_string()).unwrap();
        let (workspace_id, published) = (&self.workspace_id, change(user.clone(), 3, 'b'));
        let route = CredentialRoute::None;
        let publication =
            providers.publish_openapi_fixture(&published, workspace_id, document, "weather", route);
        let provider = publication.await.unwrap();
        let key = ToolKey::parse("getForecast").unwrap();
        let target = ToolPolicyTarget::new(workspace_id.clone(), provider.id().clone(), key);
        let policies = ToolPolicyModule::new(self.database.clone(), self.workspaces.clone());
        let approval = ToolAccessState::ApprovalRequired;
        let required = change(user.clone(), 4, 'c');
        let required = policies.set_access_state(&required, target, approval);
        required.await.unwrap();
    }

    /// Holds the stub's first reply, `reply`, until the test releases it.
    /// The receiver hears when that request arrives.
    pub(super) async fn hold_first_reply(
        &self,
        reply: ResponseTemplate,
    ) -> (oneshot::Receiver<()>, mpsc::Sender<()>) {
        let (arrived, heard) = oneshot::channel();
        let (release, released) = mpsc::channel();
        let held = Held {
            arrived: Mutex::new(Some(arrived)),
            released: Mutex::new(released),
            reply,
        };
        Mock::given(any())
            .respond_with(held)
            .up_to_n_times(1)
            .mount(&self.model)
            .await;
        (heard, release)
    }

    /// Holds the stub's first reply whose request body contains `needle`.
    pub(super) async fn hold_reply_matching(
        &self,
        needle: &str,
        reply: ResponseTemplate,
    ) -> (oneshot::Receiver<()>, mpsc::Sender<()>) {
        let (arrived, heard) = oneshot::channel();
        let (release, released) = mpsc::channel();
        let held = Held {
            arrived: Mutex::new(Some(arrived)),
            released: Mutex::new(released),
            reply,
        };
        Mock::given(body_string_contains(needle))
            .respond_with(held)
            .up_to_n_times(1)
            .mount(&self.model)
            .await;
        (heard, release)
    }
    /// The stored `turn_number` values of `sub_agent_id` in chronological order.
    async fn turn_numbers(&self, sub_agent_id: &str) -> Vec<Option<i32>> {
        let statement = Query::select()
            .column(Alias::new("turn_number"))
            .from(Alias::new("sub_agent_turns"))
            .and_where(Expr::col(Alias::new("workspace_id")).eq(self.workspace_id.to_string()))
            .and_where(Expr::col(Alias::new("sub_agent_id")).eq(sub_agent_id))
            .order_by(Alias::new("started_at_unix_nanos"), Order::Asc)
            .order_by(Alias::new("id"), Order::Asc)
            .to_owned();
        let rows: Vec<(Option<i32>,)> = self.database.fetch_all(statement).await.unwrap();
        rows.into_iter().map(|(number,)| number).collect()
    }

    /// Sends a follow-up message that runs one `exec` tool call and returns the
    /// completed Turn page and the child Run's ID.
    async fn follow_up_exec(
        &self,
        tools: &dyn SubAgentTools,
        task_id: &TaskId,
        sub_agent_id: &str,
        intent: &str,
        program: &str,
        answer: &str,
    ) -> (Value, RunId) {
        self.model.reset().await;
        let exec = tool_call(
            "call_exec",
            "exec",
            &json!({"task_id": task_id.as_str(), "intent": intent, "program": program}),
        );
        Mock::given(any())
            .respond_with(tool_calls(&[exec]))
            .up_to_n_times(1)
            .mount(&self.model)
            .await;
        self.model_answers(reply(answer)).await;
        let caller = self.caller();
        let send = json!({"sub_agent_id": sub_agent_id, "message": intent});
        result(call(tools, &caller, "agent", send).await);
        let wait = json!({"sub_agent_id": sub_agent_id, "wait_ms": 30_000});
        let page = result(call(tools, &caller, "agent", wait).await);
        assert_eq!(field(&page, "answer"), answer, "{page}");
        let run_id = RunId::parse(
            field(&page, "steps")[0]
                .get("run_id")
                .and_then(Value::as_str)
                .unwrap(),
        )
        .unwrap();
        (page, run_id)
    }
}

/// A reply the stub sends once the test releases it.
struct Held {
    arrived: Mutex<Option<oneshot::Sender<()>>>,
    released: Mutex<mpsc::Receiver<()>>,
    reply: ResponseTemplate,
}

impl Respond for Held {
    fn respond(&self, _request: &Request) -> ResponseTemplate {
        if let Some(arrived) = self.arrived.lock().unwrap().take() {
            arrived.send(()).unwrap();
        }
        self.released
            .lock()
            .unwrap()
            .recv_timeout(EVENTUALLY)
            .unwrap();
        self.reply.clone()
    }
}

/// Whether each request the stub received holds `text`.
async fn holds(model: &MockServer, text: &str) -> Vec<bool> {
    let requests = model.received_requests().await.unwrap();
    let bodies = requests
        .iter()
        .map(|request| String::from_utf8_lossy(&request.body));
    bodies.map(|body| body.contains(text)).collect()
}

// Catches: a step without the run_id that its result names, and steps that
// vanish once the Turn ends.
#[tokio::test]
async fn the_steps_show_while_a_turn_runs_and_after_it_ends() {
    let lead = Lead::new().await;
    lead.model_answers(no_reply()).await;
    let (tools, caller) = (lead.tools(), lead.caller());
    let started = lead.agent(&*tools).await;
    let sub_agent_id = field(&started, "sub_agent_id");
    let run_id = lead
        .exec(&*tools, field(&started, "task_id"), "return 1;")
        .await;
    lead.exec_step(sub_agent_id, "Read the birds", &run_id)
        .await;

    let by_id = json!({"sub_agent_id": sub_agent_id});
    let running = result(call(&*tools, &caller, "agent", by_id.clone()).await);
    let canceled = result(call(&*tools, &caller, "cancelAgent", by_id).await);

    let steps = json!([{"intent": "Read the birds", "run_id": run_id}]);
    assert_eq!(field(&started, "steps"), &json!([]));
    assert_eq!(
        (field(&running, "state"), field(&running, "steps")),
        (&json!("running"), &steps)
    );
    assert_eq!(
        (field(&canceled, "state"), field(&canceled, "steps")),
        (&json!("canceled"), &steps)
    );
}

// Catches: a search that the steps leave out, or show without what it looked
// for or with a run_id.
#[tokio::test]
async fn a_search_is_a_step_with_its_query_and_no_run_id() {
    let lead = Lead::new().await;
    lead.model_answers(no_reply()).await;
    let tools = lead.tools();
    let started = lead.agent(&*tools).await;
    let sub_agent_id = field(&started, "sub_agent_id");
    let paths = [
        "coral.providers.billing.listInvoices",
        "coral.providers.billing.getInvoice",
    ];
    let searches = [json!({"query": "list invoices"}), json!({"paths": paths})];
    for (id, arguments) in ["call_1", "call_2"].into_iter().zip(searches) {
        let search = tool_call(id, "search", &arguments);
        lead.step(sub_agent_id, search, json!({"hits": []}).to_string(), None)
            .await;
    }

    let by_id = json!({"sub_agent_id": sub_agent_id});
    let waited = result(call(&*tools, &lead.caller(), "agent", by_id).await);

    let read = "Read the declarations of coral.providers.billing.listInvoices, coral.providers.billing.getInvoice";
    let steps = json!([{"intent": "list invoices"}, {"intent": read}]);
    assert_eq!(field(&waited, "steps"), &steps);
}

// Catches: a Run that waits for a person hidden from the lead, a request
// without the page where the person acts, and a wait that holds on past a
// request its cursor has not seen.
#[tokio::test]
async fn a_run_that_waits_for_a_person_shows_the_lead_needs_action() {
    let lead = Lead::new().await;
    lead.model_answers(no_reply()).await;
    lead.forecast_needs_approval().await;
    let tools = lead.tools();
    let started = lead.agent(&*tools).await;
    let program = "return await coral.providers.weather.getForecast({});";
    let run_id = lead
        .exec(&*tools, field(&started, "task_id"), program)
        .await;
    lead.exec_step(
        field(&started, "sub_agent_id"),
        "Read the forecast",
        &run_id,
    )
    .await;
    let wait = json!({"sub_agent_id": field(&started, "sub_agent_id"), "cursor": field(&started, "next_cursor"), "wait_ms": 30_000});

    let asked_at = Instant::now();
    let waited = result(call(&*tools, &lead.caller(), "agent", wait).await);

    assert!(
        asked_at.elapsed() < Duration::from_secs(30),
        "the wait ran out"
    );
    assert_eq!(field(&waited, "state"), "needs_action", "{waited}");
    let action = field(&waited, "required_actions").get(0).unwrap();
    assert_eq!(field(action, "run_id"), &run_id);
    assert_eq!(field(action, "kind"), "invocation_approval");
    let page = format!(
        "https://reef.example.test/workspaces/{}/approvals/{}",
        lead.workspace_id,
        field(action, "request_id").as_str().unwrap()
    );
    assert_eq!(field(action, "url"), &json!(page));
}

// Catches: a message the lead sends during a Turn that the next model call
// misses, and one that arrives as the Sub-agent answers and is dropped or
// answered by a second Turn.
#[tokio::test]
async fn a_message_during_a_turn_reaches_its_next_model_call() {
    let tool_call = tool_calls(&[tool_call("call_1", "nothing", &json!({}))]);
    for first_reply in [tool_call, reply("Twelve.")] {
        let lead = Lead::new().await;
        let (tools, caller) = (lead.tools(), lead.caller());
        Mock::given(body_string_contains(REPLY))
            .respond_with(reply("Seven."))
            .mount(&lead.model)
            .await;
        let (arrived, release) = lead.hold_first_reply(first_reply).await;
        let started = lead.agent(&*tools).await;
        let sub_agent_id = field(&started, "sub_agent_id");
        arrived.await.unwrap();

        let message = json!({"sub_agent_id": sub_agent_id, "message": REPLY});
        let messaged = result(call(&*tools, &caller, "agent", message).await);
        release.send(()).unwrap();
        let wait = json!({"sub_agent_id": sub_agent_id, "wait_ms": 30_000});
        let waited = result(call(&*tools, &caller, "agent", wait).await);

        assert_eq!(field(&messaged, "state"), "running");
        assert_eq!(field(&waited, "answer"), "Seven.", "{waited}");
        assert_eq!(holds(&lead.model, REPLY).await, [false, true]);
        let sub_agent_id = sub_agent_id.as_str().unwrap();
        let turn = lead
            .sub_agents()
            .turn(&lead.actor, &lead.workspace_id, sub_agent_id)
            .await;
        let turn_id = turn.unwrap().id;
        let turn =
            repository::turn_messages(&*lead.database, &lead.workspace_id, sub_agent_id, &turn_id);
        assert_eq!(
            turn.await.unwrap(),
            lead.thread(sub_agent_id).await,
            "one Turn"
        );
    }
}

// Catches: a message after the Turn ended that is lost, refused for that Turn's
// cursor, or answered by a new Turn without the earlier conversation.
#[tokio::test]
async fn a_message_after_a_turn_starts_a_new_turn_on_the_same_thread() {
    let lead = Lead::new().await;
    Mock::given(body_string_contains(REPLY))
        .respond_with(reply("Seven."))
        .mount(&lead.model)
        .await;
    lead.model_answers(reply("Twelve.")).await;
    let (tools, caller) = (lead.tools(), lead.caller());
    let started = lead.agent(&*tools).await;
    let sub_agent_id = field(&started, "sub_agent_id");
    let wait = json!({"sub_agent_id": sub_agent_id, "wait_ms": 30_000});
    let first = result(call(&*tools, &caller, "agent", wait.clone()).await);

    let ended = field(&first, "next_cursor");
    let message = json!({"sub_agent_id": sub_agent_id, "message": REPLY, "cursor": ended});
    result(call(&*tools, &caller, "agent", message).await);
    let second = result(call(&*tools, &caller, "agent", wait).await);

    assert_eq!(field(&first, "answer"), "Twelve.");
    assert_eq!(field(&second, "answer"), "Seven.", "{second}");
    assert_ne!(
        field(&first, "next_cursor"),
        field(&second, "next_cursor"),
        "a new Turn"
    );
    assert_eq!(holds(&lead.model, "Twelve.").await, [false, true]);
    assert_eq!(holds(&lead.model, MESSAGE).await, [true, true]);
}

// Catches: a wait that takes another Sub-agent's cursor as its own, and a
// cancel that takes a cursor at all.
#[tokio::test]
async fn wait_and_cancel_refuse_a_cursor_of_another_turn() {
    let lead = Lead::new().await;
    lead.model_answers(no_reply()).await;
    let (tools, caller) = (lead.tools(), lead.caller());
    let first = lead.agent(&*tools).await;
    let second = lead.agent(&*tools).await;
    let foreign = json!({"sub_agent_id": field(&first, "sub_agent_id"), "cursor": field(&second, "next_cursor")});

    let waited = call(&*tools, &caller, "agent", foreign.clone()).await;
    let canceled = call(&*tools, &caller, "cancelAgent", foreign).await;

    assert_eq!(refusal(waited), "belongs to another turn of the agent");
    let takes = "unknown field `cursor`, expected `sub_agent_id`";
    assert_eq!(refusal(canceled), takes);
    let unchanged = json!({"sub_agent_id": field(&first, "sub_agent_id")});
    let unchanged = result(call(&*tools, &caller, "agent", unchanged).await);
    assert_eq!(field(&unchanged, "state"), "running");
}

// Catches: Turn numbers that skip or miscount Turns with zero Runs, fail when
// earlier Turns have NULL `turn_number` (rolling upgrade), fail to record
// `(sub_agent_id, sub_agent_turn)` inside `exec`, or change `AgentResult` /
// `AgentStep` fields.
#[tokio::test]
async fn turn_numbers_count_every_turn_and_record_provenance_on_runs() {
    use std::num::NonZeroU32;

    use coral_task::SubAgentOrigin;

    let lead = Lead::new().await;
    let (tools, task_id) = (lead.tools(), lead.task().await);

    // Turn 1 runs only `search` (0 Runs) and completes.
    let search = tool_call("call_search", "search", &json!({"query": "invoices"}));
    Mock::given(any())
        .respond_with(tool_calls(&[search]))
        .up_to_n_times(1)
        .mount(&lead.model)
        .await;
    Mock::given(any())
        .respond_with(reply("Found nothing yet."))
        .up_to_n_times(1)
        .mount(&lead.model)
        .await;
    let (sub_agent_id, first_turn) = lead.turn(&*tools, &task_id).await;
    assert_eq!(field(&first_turn, "state"), "completed", "{first_turn}");
    assert_eq!(lead.turn_numbers(&sub_agent_id).await, [Some(1)]);

    // Turn 2 starts a Run even though Turn 1 ran 0 Runs: `sub_agent_turn = 2`.
    lead.clock.set(NOON.saturating_add(Duration::from_secs(1)));
    let (second_turn, run_2_id) = lead
        .follow_up_exec(
            &*tools,
            &task_id,
            &sub_agent_id,
            "Compute turn two",
            "return 42;",
            "Forty-two.",
        )
        .await;
    assert_eq!(lead.turn_numbers(&sub_agent_id).await, [Some(1), Some(2)]);
    let mut step_keys: Vec<&str> = field(&second_turn, "steps")[0]
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    step_keys.sort_unstable();
    assert_eq!(step_keys, ["intent", "run_id"]);

    // Simulate previous-release Turn rows with NULL `turn_number`, then start Turn 3.
    lead.clock.set(NOON.saturating_add(Duration::from_secs(2)));
    lead.fixture
        .execute_fixture_sql(&format!(
            "UPDATE sub_agent_turns SET turn_number = NULL WHERE sub_agent_id = '{sub_agent_id}'"
        ))
        .await
        .expect("clear turn_number to simulate previous-release rows");
    let (_, run_3_id) = lead
        .follow_up_exec(
            &*tools,
            &task_id,
            &sub_agent_id,
            "Compute turn three",
            "return 99;",
            "Ninety-nine.",
        )
        .await;
    assert_eq!(
        lead.turn_numbers(&sub_agent_id).await,
        [None, None, Some(3)]
    );

    let tasks = &lead.modules.tasks;
    let interactions = tasks
        .interactions(&lead.actor, &lead.workspace_id, &task_id, None, 20)
        .await
        .unwrap();
    let expected_turn_2 = SubAgentOrigin::new(&sub_agent_id, NonZeroU32::new(2).unwrap()).unwrap();
    let expected_turn_3 = SubAgentOrigin::new(&sub_agent_id, NonZeroU32::new(3).unwrap()).unwrap();
    let (mut saw_lead, mut saw_run_2, mut saw_run_3) = (false, false, false);
    for entry in &interactions {
        if entry.run.as_ref() == Some(&run_2_id) {
            assert_eq!(entry.sub_agent.as_ref(), Some(&expected_turn_2));
            saw_run_2 = true;
        } else if entry.run.as_ref() == Some(&run_3_id) {
            assert_eq!(entry.sub_agent.as_ref(), Some(&expected_turn_3));
            saw_run_3 = true;
        } else {
            assert_eq!(
                entry.sub_agent, None,
                "direct lead Run must leave origin unset"
            );
            saw_lead = true;
        }
    }
    assert!(saw_lead && saw_run_2 && saw_run_3);

    let inspected = tasks
        .inspect_run(
            &lead.modules.runs,
            &lead.actor,
            &lead.workspace_id,
            &run_2_id,
            &coral_run::RunInspection::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        inspected.submission.unwrap().interaction.sub_agent.as_ref(),
        Some(&expected_turn_2)
    );
}

// Catches: provenance written after `first_wait` instead of in `submit`'s
// `begin` commit before Run acceptance, which loses `(sub_agent_id,
// sub_agent_turn)` when a Turn is canceled while `exec` waits on its Run.
#[tokio::test]
async fn exec_records_sub_agent_origin_before_wait_even_when_turn_is_canceled() {
    use std::num::NonZeroU32;

    use coral_task::SubAgentOrigin;

    let lead = Lead::new().await;
    let (tools, caller, task_id) = (lead.tools(), lead.caller(), lead.task().await);
    let endless = json!({
        "task_id": task_id.as_str(),
        "intent": "Long child run",
        "program": "while (true) {}",
        "wait_ms": 30_000,
    });
    Mock::given(any())
        .respond_with(tool_calls(&[tool_call("call_1", "exec", &endless)]))
        .up_to_n_times(1)
        .mount(&lead.model)
        .await;
    lead.model_answers(no_reply()).await;

    let agent = json!({"task_id": task_id.as_str(), "message": MESSAGE});
    let started = result(call(&*tools, &caller, "agent", agent).await);
    let sub_agent_id = field(&started, "sub_agent_id").as_str().unwrap().to_owned();

    let (tasks, deadline) = (
        &lead.modules.tasks,
        tokio::time::Instant::now() + EVENTUALLY,
    );
    let mut changes = lead.database.wait_for_changes(deadline);
    let child_run = loop {
        let read_at = tokio::time::Instant::now();
        let attempts = tasks
            .interactions(&lead.actor, &lead.workspace_id, &task_id, None, 10)
            .await
            .unwrap();
        if let Some(child) = attempts
            .into_iter()
            .find(|attempt| attempt.intent.as_str() == "Long child run" && attempt.run.is_some())
        {
            break child;
        }
        assert!(changes.pause(read_at).await, "exec did not submit its Run");
    };

    let expected = SubAgentOrigin::new(&sub_agent_id, NonZeroU32::MIN).unwrap();
    // Already committed in `begin` before Run acceptance and `first_wait`.
    assert_eq!(child_run.sub_agent.as_ref(), Some(&expected));

    let canceled = result(
        call(
            &*tools,
            &caller,
            "cancelAgent",
            json!({"sub_agent_id": sub_agent_id}),
        )
        .await,
    );
    assert_eq!(field(&canceled, "state"), "canceled", "{canceled}");

    let run_id = child_run.run.unwrap();
    let inspected = tasks
        .inspect_run(
            &lead.modules.runs,
            &lead.actor,
            &lead.workspace_id,
            &run_id,
            &coral_run::RunInspection::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        inspected.submission.unwrap().interaction.sub_agent.as_ref(),
        Some(&expected)
    );
}

async fn wait_for_task_runs(lead: &Lead, task_id: &TaskId) {
    let interactions = lead
        .modules
        .tasks
        .interactions(&lead.actor, &lead.workspace_id, task_id, None, 10)
        .await
        .unwrap();
    for interaction in interactions {
        if let Some(run_id) = interaction.run {
            let observed = lead
                .modules
                .runs
                .observe(
                    &lead.actor,
                    &lead.workspace_id,
                    &run_id,
                    &coral_run::RunObservation::initial(Duration::from_secs(10)).unwrap(),
                )
                .await
                .unwrap();
            assert!(observed.state().is_terminal());
        }
    }
}

async fn start_lead_task(lead: &Lead, intent: &str, started_at: UnixNanos) -> TaskId {
    lead.clock.set(started_at);
    lead.modules
        .tasks
        .start(
            &lead.actor,
            &lead.workspace_id,
            TaskIntent::parse(intent).unwrap(),
            started_at,
        )
        .await
        .unwrap()
        .id()
        .clone()
}

// Catches: resuming a Sub-agent from another Task leaving the Sub-agent's
// owning Task `last_activity_at` stale in `task_records` (so `due_groups`
// re-selects it ahead of genuinely expired Tasks) or deleting its active Turn.
#[tokio::test]
async fn continuing_a_sub_agent_from_another_task_protects_its_turn_from_history_expiry() {
    let lead = Lead::new_with_manual_module_clock().await;
    let start_at = NOON;
    let tools = lead.tools();
    let caller = lead.caller();

    let task_a = start_lead_task(&lead, "Originating Sub-agent Task", start_at).await;
    Mock::given(any())
        .respond_with(reply("First answer"))
        .up_to_n_times(1)
        .mount(&lead.model)
        .await;
    let (sub_agent_id, first) = lead.turn(&*tools, &task_a).await;
    assert_eq!(field(&first, "state"), "completed", "{first}");
    wait_for_task_runs(&lead, &task_a).await;

    let stale_task_at = start_at.checked_add(Duration::from_secs(1)).unwrap();
    let stale_task = start_lead_task(&lead, "Unrelated stale Task", stale_task_at).await;

    // 31 days later, resume the Sub-agent from Task B while holding the model reply.
    let resume_at = start_at
        .checked_add(coral_task::HISTORY_RETENTION)
        .unwrap()
        .checked_add(Duration::from_hours(24))
        .unwrap();
    let task_b = start_lead_task(&lead, "Resuming Task", resume_at).await;
    let (heard, release) = lead.hold_first_reply(reply("Second answer")).await;
    let resume_args = json!({
        "task_id": task_b.as_str(),
        "sub_agent_id": sub_agent_id,
        "message": REPLY,
        "wait_ms": 0,
    });
    let resumed = result(call(&*tools, &caller, "agent", resume_args).await);
    assert_eq!(field(&resumed, "state"), "running", "{resumed}");
    heard.await.unwrap();

    // With `bound = 1`, `stale_task` (started 1s after `task_a`) expires in one
    // unit only if `next_turn` updated `task_a`'s `last_activity_at` past `stale_task`.
    assert_eq!(
        lead.modules
            .tasks
            .expire_history(resume_at, 1)
            .await
            .unwrap(),
        coral_task::ExpiredHistory {
            groups: 1,
            standalone_runs: 0,
            reached_bound: false,
        }
    );
    assert!(matches!(
        lead.modules
            .tasks
            .get(&lead.actor, &lead.workspace_id, &stale_task)
            .await,
        Err(coral_task::Error::TaskNotFound)
    ));

    release.send(()).unwrap();
    let wait_args = json!({"sub_agent_id": sub_agent_id, "wait_ms": 30_000});
    let finished = result(call(&*tools, &caller, "agent", wait_args).await);
    assert_eq!(field(&finished, "state"), "completed", "{finished}");
    assert_eq!(field(&finished, "answer"), "Second answer", "{finished}");

    let before_new_cutoff = resume_at
        .checked_add(coral_task::HISTORY_RETENTION)
        .unwrap()
        .checked_sub(Duration::from_nanos(1))
        .unwrap();
    assert_eq!(
        lead.modules
            .tasks
            .expire_history(before_new_cutoff, 500)
            .await
            .unwrap(),
        coral_task::ExpiredHistory::default()
    );
}

// Catches: `SubAgents::add_unread` failing to advance the owning Task's
// `last_activity_at` within an active Turn lease or accepting a steering
// message after the Task closed.
#[tokio::test]
async fn steering_a_running_sub_agent_refreshes_task_activity_and_requires_open_task() {
    let lead = Lead::new_with_manual_module_clock().await;
    let start_at = NOON;
    let tools = lead.tools();
    let caller = lead.caller();

    let task_a = start_lead_task(&lead, "Steered Sub-agent Task", start_at).await;
    let stale_at = start_at.checked_add(Duration::from_secs(1)).unwrap();
    let stale_task = start_lead_task(&lead, "Older than steered Task", stale_at).await;

    lead.clock.set(start_at);
    let (heard, release) = lead.hold_first_reply(reply("First model pass")).await;
    Mock::given(any())
        .respond_with(reply("Steered final answer"))
        .mount(&lead.model)
        .await;
    let start_args = json!({"task_id": task_a.as_str(), "message": REPLY, "wait_ms": 0});
    let started = result(call(&*tools, &caller, "agent", start_args).await);
    let sub_agent_id = field(&started, "sub_agent_id").as_str().unwrap().to_owned();
    heard.await.unwrap();
    wait_for_task_runs(&lead, &task_a).await;

    // Advance 10s (within the 30s `TURN_LEASE`) so `message` takes `add_unread`.
    let steer_at = start_at.checked_add(Duration::from_secs(10)).unwrap();
    lead.clock.set(steer_at);
    let steer_args = json!({"sub_agent_id": &sub_agent_id, "message": "More detail", "wait_ms": 0});
    let steered = result(call(&*tools, &caller, "agent", steer_args).await);
    assert_eq!(field(&steered, "state"), "running", "{steered}");

    // Before closing `task_a`: at `stale_at + 30d` (9s before `steer_at + 30d`),
    // `bound = 1` expires `stale_task` in one unit only if `add_unread`
    // advanced `task_a` past `stale_at`.
    let stale_due = stale_at.checked_add(coral_task::HISTORY_RETENTION).unwrap();
    assert_eq!(
        lead.modules
            .tasks
            .expire_history(stale_due, 1)
            .await
            .unwrap(),
        coral_task::ExpiredHistory {
            groups: 1,
            standalone_runs: 0,
            reached_bound: false,
        }
    );
    assert!(matches!(
        lead.modules
            .tasks
            .get(&lead.actor, &lead.workspace_id, &stale_task)
            .await,
        Err(coral_task::Error::TaskNotFound)
    ));

    // Closing `task_a` while Turn 1 still runs rejects further steering with
    // `TaskClosed` without mutating the thread or queued unread messages.
    lead.modules
        .tasks
        .end(
            &lead.actor,
            &lead.workspace_id,
            &task_a,
            coral_task::TaskOutcome::Success,
            None,
            steer_at,
        )
        .await
        .unwrap();
    let thread_before = lead.thread(&sub_agent_id).await;
    let unread_query = || {
        sea_query::Query::select()
            .column(sea_query::Alias::new("unread_messages"))
            .from(sea_query::Alias::new("sub_agent_turns"))
            .and_where(
                sea_query::Expr::col(sea_query::Alias::new("sub_agent_id")).eq(&sub_agent_id),
            )
            .to_owned()
    };
    let unread_before: Vec<(Option<String>,)> =
        lead.database.fetch_all(unread_query()).await.unwrap();

    let after_close = steer_at.checked_add(Duration::from_secs(5)).unwrap();
    lead.clock.set(after_close);
    assert!(matches!(
        lead.sub_agents()
            .message(&lead.actor, &lead.workspace_id, &sub_agent_id, "Too late")
            .await,
        Err(crate::sub_agents::Error::Task(
            coral_task::Error::TaskClosed
        ))
    ));
    let closed_err = call(
        &*tools,
        &caller,
        "agent",
        json!({"sub_agent_id": &sub_agent_id, "message": "Too late", "wait_ms": 0}),
    )
    .await;
    let Err(ToolCallError::Protocol(error)) = closed_err else {
        panic!("expected TaskClosed protocol refusal");
    };
    assert_eq!(error.message, "you can no longer use the task of this run");
    assert_eq!(lead.thread(&sub_agent_id).await, thread_before);
    let unread_after: Vec<(Option<String>,)> =
        lead.database.fetch_all(unread_query()).await.unwrap();
    assert_eq!(unread_after, unread_before);

    // Note: ending `task_a` cancels Turn 1 (`a_turn_whose_task_ends_stops_as_canceled`);
    // verify the rejected steering text was never stored in the model requests.
    release.send(()).unwrap();
    for req in lead.model.received_requests().await.unwrap() {
        let body = String::from_utf8_lossy(&req.body);
        assert!(!body.contains("Too late"), "{body}");
    }
}

// Catches: passive polling of a long-lapsed Sub-agent Turn stamping `ended_at`
// with the poll instant (`now`) and extending Task retention past 30 days.
#[tokio::test]
async fn polling_a_lapsed_sub_agent_turn_does_not_extend_task_retention() {
    let lead = Lead::new_with_manual_module_clock().await;
    let start_at = NOON;

    // Seed a `running` Turn whose hosting instance crashed (no live `hold_lease`
    // loop), with `lease_expires_at = start_at + 30s`.
    let task_a = start_lead_task(&lead, "Lapsed Sub-agent Task", start_at).await;
    let sub_agent_id = "height-word-database-library";
    let lease_end = start_at.checked_add(Duration::from_secs(30)).unwrap();
    seed_turn_row(
        &lead,
        sub_agent_id,
        "turn-lapsed",
        &task_a,
        "running",
        start_at,
        lease_end,
    )
    .await;

    // 29 days later, a reader polls the Sub-agent; passive interruption marks
    // the lapsed Turn interrupted without extending retention to Day 59.
    let poll_at = start_at.checked_add(Duration::from_hours(29 * 24)).unwrap();
    lead.clock.set(poll_at);
    let polled = lead
        .sub_agents()
        .turn(&lead.actor, &lead.workspace_id, sub_agent_id)
        .await
        .unwrap();
    assert!(matches!(
        polled.state,
        crate::sub_agents::TurnState::Interrupted
    ));

    let due_after_lapse = lease_end
        .checked_add(coral_task::HISTORY_RETENTION)
        .unwrap();
    assert_eq!(
        lead.modules
            .tasks
            .expire_history(due_after_lapse, 500)
            .await
            .unwrap(),
        coral_task::ExpiredHistory {
            groups: 1,
            standalone_runs: 0,
            reached_bound: false,
        }
    );
    assert!(matches!(
        lead.modules
            .tasks
            .get(&lead.actor, &lead.workspace_id, &task_a)
            .await,
        Err(coral_task::Error::TaskNotFound)
    ));
}

async fn seed_turn_row(
    lead: &Lead,
    sa_id: &str,
    turn_id: &str,
    task_id: &TaskId,
    state: &str,
    started_at: UnixNanos,
    lease_expires_at: UnixNanos,
) {
    for sql in [
        format!(
            "INSERT INTO sub_agent_records (id, workspace_id, task_id, principal_id, principal_kind) \
             VALUES ('{sa_id}', '{}', '{task_id}', '{}', 'user')",
            lead.workspace_id,
            lead.actor.principal().id().as_str(),
        ),
        format!(
            "INSERT INTO sub_agent_turns (id, workspace_id, sub_agent_id, turn_number, state, started_at_unix_nanos, lease_expires_at_unix_nanos) \
             VALUES ('{turn_id}', '{}', '{sa_id}', 1, '{state}', {}, {})",
            lead.workspace_id,
            started_at.get(),
            lease_expires_at.get(),
        ),
        format!(
            "INSERT INTO sub_agent_thread_messages (workspace_id, sub_agent_id, position, turn_id, role, content_json) \
             VALUES ('{}', '{sa_id}', 0, '{turn_id}', 'user', '[]')",
            lead.workspace_id,
        ),
    ] {
        lead.fixture.execute_fixture_sql(&sql).await.unwrap();
    }
}

// Catches: `hold_task_turn_evidence` missing later keyset pages when a Task
// holds more running Turns than one lock page (64) or treating an unknown
// persisted `sub_agent_turns.state` as ended and cascade-deleting the group.
#[tokio::test]
async fn sub_agent_retention_pages_running_turns_and_fails_closed_on_corrupt_turn_state() {
    let lead = Lead::new_with_manual_module_clock().await;
    let start_at = NOON;

    let paged_task = start_lead_task(&lead, "Many running Sub-agent Turns", start_at).await;
    let corrupt_at = start_at.checked_add(Duration::from_secs(1)).unwrap();
    let corrupt_task = start_lead_task(&lead, "Corrupt Sub-agent Turn", corrupt_at).await;

    let early_lease = start_at.checked_add(Duration::from_secs(30)).unwrap();
    let late_lease = start_at
        .checked_add(coral_task::HISTORY_RETENTION)
        .unwrap()
        .checked_add(Duration::from_secs(60))
        .unwrap();

    // Seed 70 running Turns (> 64 page size); only the highest-ID Turn on page 2
    // holds `late_lease`, proving keyset paging reads and locks past page 1.
    for idx in 0..70_u32 {
        let lease = if idx == 69 { late_lease } else { early_lease };
        let (sa_id, turn_id) = (format!("sa-page-{idx:03}"), format!("turn-page-{idx:03}"));
        seed_turn_row(
            &lead,
            &sa_id,
            &turn_id,
            &paged_task,
            "running",
            start_at,
            lease,
        )
        .await;
    }
    seed_turn_row(
        &lead,
        "sa-corrupt",
        "turn-corrupt",
        &corrupt_task,
        "bogus",
        corrupt_at,
        early_lease,
    )
    .await;

    // At `(start_at + 30s) + 30d`: page 1's 64 leases have all lapsed by 30d,
    // so only page 2's `turn-page-069` (`late_lease`) protects `paged_task`,
    // while `corrupt_task` fails closed (`CorruptData`) and is skipped.
    let after_early_leases = early_lease
        .checked_add(coral_task::HISTORY_RETENTION)
        .unwrap();
    assert!(matches!(
        lead.modules
            .tasks
            .expire_group(&lead.workspace_id, &corrupt_task, after_early_leases)
            .await,
        Err(coral_task::Error::CorruptData(_))
    ));
    assert_eq!(
        lead.modules
            .tasks
            .expire_history(after_early_leases, 500)
            .await
            .unwrap(),
        coral_task::ExpiredHistory::default()
    );
    lead.modules
        .tasks
        .get(&lead.actor, &lead.workspace_id, &paged_task)
        .await
        .unwrap();
    lead.modules
        .tasks
        .get(&lead.actor, &lead.workspace_id, &corrupt_task)
        .await
        .unwrap();

    // Once `late_lease + 30d` passes, `paged_task` expires while `corrupt_task` remains untouched.
    let after_late_lease = late_lease
        .checked_add(coral_task::HISTORY_RETENTION)
        .unwrap();
    assert_eq!(
        lead.modules
            .tasks
            .expire_history(after_late_lease, 500)
            .await
            .unwrap(),
        coral_task::ExpiredHistory {
            groups: 1,
            standalone_runs: 0,
            reached_bound: false,
        }
    );
    assert!(matches!(
        lead.modules
            .tasks
            .get(&lead.actor, &lead.workspace_id, &paged_task)
            .await,
        Err(coral_task::Error::TaskNotFound)
    ));
    lead.modules
        .tasks
        .get(&lead.actor, &lead.workspace_id, &corrupt_task)
        .await
        .unwrap();
}

// Catches: `hold_task_turn_evidence` ignoring `sub_agent_turns.ended_at_unix_nanos`
// on a completed Turn whose `ended_at` is later than `task_records.last_activity_at`.
#[tokio::test]
async fn completed_sub_agent_turn_ended_at_extends_task_retention_window() {
    let lead = Lead::new_with_manual_module_clock().await;
    let start_at = NOON;
    let tools = lead.tools();
    let caller = lead.caller();

    let task_a = start_lead_task(&lead, "Turn ends after Task activity", start_at).await;
    let (heard, release) = lead.hold_first_reply(reply("Finished later")).await;
    let start_args = json!({"task_id": task_a.as_str(), "message": REPLY, "wait_ms": 0});
    let started = result(call(&*tools, &caller, "agent", start_args).await);
    let sub_agent_id = field(&started, "sub_agent_id").to_owned();
    heard.await.unwrap();
    wait_for_task_runs(&lead, &task_a).await;

    let ended_at = start_at.checked_add(Duration::from_secs(10)).unwrap();
    lead.clock.set(ended_at);
    release.send(()).unwrap();
    let finished = result(
        call(
            &*tools,
            &caller,
            "agent",
            json!({"sub_agent_id": sub_agent_id, "wait_ms": 30_000}),
        )
        .await,
    );
    assert_eq!(field(&finished, "state"), "completed", "{finished}");

    let due_at_ended = ended_at.checked_add(coral_task::HISTORY_RETENTION).unwrap();
    let before_due = due_at_ended.checked_sub(Duration::from_nanos(1)).unwrap();
    assert_eq!(
        lead.modules
            .tasks
            .expire_history(before_due, 500)
            .await
            .unwrap(),
        coral_task::ExpiredHistory::default()
    );
    assert_eq!(
        lead.modules
            .tasks
            .expire_history(due_at_ended, 500)
            .await
            .unwrap(),
        coral_task::ExpiredHistory {
            groups: 1,
            standalone_runs: 0,
            reached_bound: false,
        }
    );
    assert!(matches!(
        lead.modules
            .tasks
            .get(&lead.actor, &lead.workspace_id, &task_a)
            .await,
        Err(coral_task::Error::TaskNotFound)
    ));
}
