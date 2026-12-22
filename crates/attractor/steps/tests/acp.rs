//! The ACP client against Petri's scripted agent
//! (`tests/testdata/scripted_acp_agent.py`), which speaks what the real
//! products speak beyond a text turn: every `session/update` variant is
//! recorded as the `acp` envelope, a permission request is allowed always
//! when no `pre_tool_use` hook is configured, the session usage extension
//! folds into the stage's metrics, an agent that requires authentication is
//! authenticated with its API-key method, and the secrets a launch names
//! reach the agent's environment, and no others, masked in every log. The hook
//! mapping itself is covered with `[[run.hooks]]` in
//! `crates/fabro/frontend/tests/hooks.rs`.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use std::{fs, future};

use attractor_steps::acp::ENVELOPE_KIND;
use attractor_steps::pebble::PebbleClient;
use attractor_steps::register;
use frontend_attractor::load;
use pebble_coding_agent::test_support::{ScriptedCall, scripted_client, text_response};
use runtime::driver::{EventObserver, ExecutionReport, ObserveError, RecoveredRun};
use runtime::engine::{EngineState, Event, EventLog, EventRecord};
use runtime::executor::{
    AcquireContext, EnvError, EnvHandle, Executor, MapSecrets, ReleaseReport, Retention,
    ScopeOutcome, ScopeSpec, SpawnEnv, SpawnTarget,
};
use runtime::frontend::{CompileInputs, NoFiles};
use runtime::ir::{CancelScopeId, ExprOrValue, Graph, RunStatus, StepEvent, Value};
use runtime::{RunOptions, Runtime};
use serde_json::json;
use smol_str::SmolStr;
use testkit::{RunDir, backend_event, log_lines, output_of, status_of};
use tokio::time::{sleep, timeout};

/// The scripted agent, copied from the test data to where a run can execute
/// it.
fn scripted_agent(dir: &RunDir) -> PathBuf {
    scripted_agent_named(dir, "scripted_acp_agent.py")
}

/// The scripted agent under `name`: named `codex-acp…`, the client takes it
/// for codex-acp.
fn scripted_agent_named(dir: &RunDir, name: &str) -> PathBuf {
    let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/testdata/scripted_acp_agent.py");
    let script =
        fs::read_to_string(&source).unwrap_or_else(|e| panic!("{}: {e}", source.display()));
    let path = dir.path().join(name);
    fs::write(&path, script).expect("write the scripted agent");
    path
}

#[expect(
    clippy::print_stderr,
    reason = "a graph that fails to lower explains itself in the test output"
)]
fn lower(text: &str) -> Graph {
    let lowered = load("test.fabro", text, &NoFiles, &CompileInputs::new());
    for d in lowered.diagnostics.iter() {
        eprintln!("{d}");
    }
    lowered.graph.expect("lowers")
}

/// A one-agent graph on the ACP backend running the scripted agent.
fn agent_graph(agent: &Path) -> Graph {
    lower(&format!(
        r#"digraph T {{
        graph [goal="Greet", backend="acp", acp.command="python3 {}"]
        start [shape=Mdiamond]
        exit [shape=Msquare]
        a [prompt="Write the file"]
        start -> a -> exit
    }}"#,
        agent.display()
    ))
}

/// The scripted agent's behaviour is chosen through `ACP_MODE` and friends
/// in the environment: set them on the scope so the agent process sees them.
fn with_env(mut graph: Graph, pairs: &[(&str, &str)]) -> Graph {
    for scope in &mut graph.body.scopes {
        for (key, value) in pairs {
            scope
                .env
                .insert((*key).into(), ExprOrValue::Value(json!(value)));
        }
    }
    graph
}

/// The node's step config, to name the agent by `acp.config` with an
/// environment the DOT attribute would have to escape.
fn node_config<'a>(graph: &'a mut Graph, name: &str) -> &'a mut Value {
    &mut graph
        .body
        .nodes
        .iter_mut()
        .find(|n| n.name == name)
        .unwrap_or_else(|| panic!("node `{name}`"))
        .step
        .config
}

fn runtime(dir: &RunDir, secrets: MapSecrets) -> Runtime {
    let mut options = RunOptions::new(dir.path());
    options.grace = Duration::from_secs(2);
    options.retention = Retention::Always;
    options.echo = false;
    register(Runtime::standard().secrets(secrets)).options(options)
}

async fn run(dir: &RunDir, graph: Graph, secrets: MapSecrets) -> ExecutionReport {
    runtime(dir, secrets)
        .run(graph)
        .await
        .expect("replay is byte-identical")
}

/// The `step.progress.recorded` custom payloads of the run, in order.
fn customs(report: &ExecutionReport) -> Vec<Value> {
    report
        .state
        .log
        .events()
        .filter_map(|event| match event {
            Event::StepProgressRecorded {
                ev: StepEvent::Custom(value),
                ..
            } => Some(value.clone()),
            _ => None,
        })
        .collect()
}

fn envelopes(report: &ExecutionReport) -> Vec<Value> {
    customs(report)
        .into_iter()
        .filter(|value| value["kind"] == ENVELOPE_KIND)
        .collect()
}

/// What an envelope is about: the update's variant, or the method for
/// anything else.
fn subject(envelope: &Value) -> String {
    envelope["event"]["update"]["sessionUpdate"]
        .as_str()
        .or_else(|| envelope["event"]["method"].as_str())
        .unwrap_or("?")
        .to_owned()
}

fn metrics(report: &ExecutionReport) -> &BTreeMap<SmolStr, Value> {
    &report
        .state
        .history()
        .iter()
        .find(|row| row.name == "a")
        .expect("agent outcome")
        .outcome
        .metrics
        .custom
}

/// Every `session/update` the agent sends, and the permission exchange, is
/// on the stream as the backend envelope: `kind = "acp"`, the stage's
/// identity, and an `event` with the session, a sequence and the tool call
/// the update names. Without a `pre_tool_use` hook the permission request is
/// allowed always, and the usage the agent reports is the stage's
/// `acp.usage`.
#[tokio::test]
async fn every_session_update_is_recorded_as_the_acp_envelope() {
    let dir = RunDir::new("acp-envelope");
    let agent = scripted_agent(&dir);
    let permission = dir.path().join("permission.json");
    let graph = with_env(agent_graph(&agent), &[
        ("ACP_MODE", "tools"),
        ("ACP_PERMISSION", permission.to_str().expect("utf-8")),
    ]);
    let report = run(&dir, graph, MapSecrets::empty()).await;
    assert_eq!(
        report.status,
        RunStatus::Success,
        "{:?}",
        report.state.errors()
    );
    assert_eq!(output_of(&report, "a")["text"], json!("done"));
    assert_eq!(
        fs::read_to_string(dir.workspace().join("hello.txt")).expect("the agent wrote the file"),
        "hello from acp\n"
    );

    let envelopes = envelopes(&report);
    let subjects: Vec<String> = envelopes.iter().map(subject).collect();
    assert_eq!(
        subjects,
        [
            "agent_thought_chunk",
            "plan",
            "tool_call",
            "session/request_permission",
            "tool_call_update",
            "tool_call",
            "tool_call_update",
            "usage_update",
            "agent_message_chunk",
        ],
        "every update in the agent's order, the permission exchange among them"
    );
    for (index, envelope) in envelopes.iter().enumerate() {
        assert_eq!(envelope["node"], "a");
        assert_eq!(envelope["attempt"], 1);
        assert!(envelope["firing"].is_number(), "{envelope}");
        assert!(envelope["scope"].is_number(), "{envelope}");
        let backend = backend_event(envelope).expect("the envelope shape a backend event has");
        assert_eq!(backend.backend, "acp");
        assert_eq!(backend.session.as_deref(), Some("sess-1"));
        assert_eq!(
            backend.stream_seq,
            Some(u64::try_from(index + 1).expect("small")),
            "one sequence per envelope"
        );
    }
    let tool_calls: Vec<Option<String>> = envelopes
        .iter()
        .filter(|e| subject(e).starts_with("tool_call") || subject(e).starts_with("session/"))
        .map(|e| backend_event(e).and_then(|b| b.tool_call))
        .collect();
    assert_eq!(
        tool_calls,
        [
            Some("call-1".to_owned()),
            Some("call-1".to_owned()),
            Some("call-1".to_owned()),
            Some("call-2".to_owned()),
            Some("call-2".to_owned()),
        ],
        "the tool call id rides on every update and exchange about a call"
    );
    let asked = envelopes
        .iter()
        .find(|e| subject(e) == "session/request_permission")
        .expect("the permission exchange");
    assert_eq!(asked["event"]["outcome"]["outcome"], "selected");
    assert_eq!(
        asked["event"]["outcome"]["optionId"], "always",
        "no pre_tool_use hook: allowed always, as Fabro's client answered"
    );
    assert!(asked["event"]["blocked"].is_null(), "{asked}");
    assert_eq!(asked["event"]["params"]["toolCall"]["toolCallId"], "call-1");
    let answered = fs::read_to_string(&permission).expect("the agent recorded the answer");
    assert!(answered.contains("\"always\""), "{answered}");
    let plan = envelopes
        .iter()
        .find(|e| subject(e) == "plan")
        .expect("plan");
    assert_eq!(
        plan["event"]["update"]["entries"][0]["content"],
        "Write hello.txt"
    );

    let metrics = metrics(&report);
    assert_eq!(metrics["acp.turns"], json!(1));
    assert_eq!(metrics["acp.usage"]["tokens"]["input"], json!(100));
    assert_eq!(metrics["acp.usage"]["tokens"]["output"], json!(50));
    assert_eq!(metrics["acp.usage"]["tokens"]["reasoning"], json!(5));
    assert_eq!(metrics["acp.usage"]["tokens"]["cache_read"], json!(20));
    assert_eq!(metrics["acp.usage"]["tokens"]["cache_write"], json!(0));
    assert_eq!(
        metrics["acp.usage"]["cost"]["usd_micros"],
        json!(12_500),
        "the session's cumulative cost, from the usage update"
    );
    assert_eq!(
        metrics["acp.context"],
        json!({ "used": 1200, "size": 200_000 }),
        "the last context window report"
    );
}

/// codex-acp, and no other agent, is offered native sub-agent sessions at
/// `initialize`. A child's updates and its permission exchange are recorded
/// under the child's own session; the stage's answer and its context window
/// come from the root session alone.
#[tokio::test]
async fn codex_subagent_sessions_are_recorded_as_their_own() {
    let dir = RunDir::new("acp-subagents");
    let agent = scripted_agent_named(&dir, "codex-acp.py");
    let initialize = dir.path().join("initialize.json");
    let graph = with_env(agent_graph(&agent), &[
        ("ACP_MODE", "subagents"),
        ("ACP_INITIALIZE_PARAMS", initialize.to_str().expect("utf-8")),
    ]);
    let report = run(&dir, graph, MapSecrets::empty()).await;
    assert_eq!(
        report.status,
        RunStatus::Success,
        "{:?}",
        report.state.errors()
    );
    let offered: Value = serde_json::from_str(
        &fs::read_to_string(&initialize).expect("the agent recorded initialize"),
    )
    .expect("json");
    assert_eq!(offered["clientCapabilities"]["subagents"], json!({}));
    assert_eq!(
        offered["clientCapabilities"]["_meta"]["jetbrains"]["air"]["capabilities"],
        json!(["nativeSubagentSessions"])
    );

    let recorded: Vec<(String, Option<String>)> = envelopes(&report)
        .iter()
        .map(|e| {
            let session = backend_event(e).and_then(|b| b.session);
            (subject(e), session)
        })
        .collect();
    let root = || Some("sess-1".to_owned());
    let child = || Some("sess-child".to_owned());
    assert_eq!(recorded, [
        ("subagent_spawned".to_owned(), root()),
        ("tool_call".to_owned(), child()),
        ("session/request_permission".to_owned(), child()),
        ("tool_call_update".to_owned(), child()),
        ("usage_update".to_owned(), child()),
        ("agent_message_chunk".to_owned(), child()),
        ("subagent_state_update".to_owned(), root()),
        ("usage_update".to_owned(), root()),
        ("agent_message_chunk".to_owned(), root()),
        ("usage_update".to_owned(), child()),
    ]);
    assert_eq!(
        output_of(&report, "a")["text"],
        json!("Reviewed."),
        "the root's text alone"
    );
    assert_eq!(
        metrics(&report)["acp.context"],
        json!({ "used": 5000, "size": 272_000 }),
        "the root's window, not the child's later report"
    );
}

/// An agent other than codex-acp is not offered sub-agent sessions.
#[tokio::test]
async fn other_agents_are_not_offered_subagent_sessions() {
    let dir = RunDir::new("acp-no-subagents");
    let agent = scripted_agent(&dir);
    let initialize = dir.path().join("initialize.json");
    let graph = with_env(agent_graph(&agent), &[
        ("ACP_MODE", "plain"),
        ("ACP_INITIALIZE_PARAMS", initialize.to_str().expect("utf-8")),
    ]);
    let report = run(&dir, graph, MapSecrets::empty()).await;
    assert_eq!(
        report.status,
        RunStatus::Success,
        "{:?}",
        report.state.errors()
    );
    let offered: Value = serde_json::from_str(
        &fs::read_to_string(&initialize).expect("the agent recorded initialize"),
    )
    .expect("json");
    assert_eq!(
        offered["clientCapabilities"],
        json!({ "fs": { "readTextFile": false, "writeTextFile": false } })
    );
}

/// An agent that refuses `session/new` with `auth_required` is
/// authenticated with the API-key method it advertised (its key already in
/// its environment from the run's secrets), and the session opens on the
/// second try.
#[tokio::test]
async fn an_agent_that_requires_authentication_gets_its_api_key_method() {
    let dir = RunDir::new("acp-auth");
    let agent = scripted_agent(&dir);
    let auth_record = dir.path().join("auth.txt");
    let mut graph = with_env(agent_graph(&agent), &[
        ("ACP_MODE", "auth"),
        ("ACP_AUTH_RECORD", auth_record.to_str().expect("utf-8")),
    ]);
    node_config(&mut graph, "a")["acp"] = json!({
        "config": {
            "command": "python3",
            "args": [agent.to_str().expect("utf-8")],
            "env": { "AGENT_KEY": { "$secret": "AGENT_KEY" } },
        }
    });
    let secrets = MapSecrets::from_pairs(&[("AGENT_KEY", "agent-secret-value")]);
    let report = run(&dir, graph, secrets).await;
    assert_eq!(
        report.status,
        RunStatus::Success,
        "{:?}",
        report.state.errors()
    );
    assert_eq!(output_of(&report, "a")["text"], json!("hello from acp"));
    assert_eq!(
        fs::read_to_string(&auth_record)
            .expect("the agent recorded the method")
            .trim(),
        "scripted-api-key",
        "the method marked `_meta.api-key`, not the login"
    );
    assert!(
        log_lines(&report)
            .iter()
            .any(|line| line.contains("authenticating with the agent's `scripted-api-key` method")),
        "{:?}",
        log_lines(&report)
    );
}

/// The agent starts with the `$secret` references its `acp.config` names
/// and nothing else of the secrets, not even a product's API key the
/// provider knows; what the agent prints of them is masked.
#[tokio::test]
async fn only_named_secrets_reach_the_agent_masked() {
    let dir = RunDir::new("acp-credentials");
    let agent = scripted_agent(&dir);
    let env_record = dir.path().join("env.json");
    let mut graph = with_env(agent_graph(&agent), &[
        ("ACP_MODE", "tools"),
        ("ACP_ENV_RECORD", env_record.to_str().expect("utf-8")),
    ]);
    node_config(&mut graph, "a")["acp"] = json!({
        "config": {
            "command": "python3",
            "args": [agent.to_str().expect("utf-8")],
            "env": { "AGENT_KEY": { "$secret": "AGENT_KEY" } },
        }
    });
    let secrets = MapSecrets::from_pairs(&[
        ("AGENT_KEY", "agent-secret-value"),
        ("GEMINI_API_KEY", "gemini-secret-value"),
        ("UNRELATED", "unrelated-secret-value"),
    ]);
    let report = run(&dir, graph, secrets).await;
    assert_eq!(
        report.status,
        RunStatus::Success,
        "{:?}",
        report.state.errors()
    );
    let seen: Value = serde_json::from_str(
        &fs::read_to_string(&env_record).expect("the agent recorded its environment"),
    )
    .expect("json");
    assert_eq!(
        seen,
        json!({ "AGENT_KEY": "agent-secret-value" }),
        "the named reference, no other secret"
    );
    let lines = log_lines(&report);
    assert!(
        lines.iter().any(|line| line == "AGENT_KEY=***"),
        "the referenced secret the agent printed is masked: {lines:?}"
    );
    let text = format!("{lines:?}");
    assert!(
        !text.contains("secret-value"),
        "no secret value in any log line: {lines:?}"
    );
}

/// A `$secret` reference the run cannot supply fails the node before the
/// agent starts, with the class every secret-less command fails with.
#[tokio::test]
async fn a_secret_reference_the_run_cannot_supply_fails_the_node() {
    let dir = RunDir::new("acp-missing-secret");
    let agent = scripted_agent(&dir);
    let mut graph = lower(&format!(
        r#"digraph T {{
        graph [goal="G", backend="acp", acp.command="python3 {}"]
        start [shape=Mdiamond]
        exit [shape=Msquare]
        a [prompt="Write the file", on_failure="exit"]
        start -> a -> exit
    }}"#,
        agent.display()
    ));
    node_config(&mut graph, "a")["acp"] = json!({
        "config": {
            "command": "python3",
            "args": [agent.to_str().expect("utf-8")],
            "env": { "AGENT_KEY": { "$secret": "NOT_THERE" } },
        }
    });
    let report = run(&dir, graph, MapSecrets::empty()).await;
    assert_eq!(report.status, RunStatus::Failed);
    assert_eq!(status_of(&report, "a").as_deref(), Some("failure"));
    let output = output_of(&report, "a");
    assert_eq!(output["failure_class"], json!("secret_unavailable"));
    assert!(
        output["failure_reason"]
            .as_str()
            .is_some_and(|reason| reason.contains("NOT_THERE")),
        "{output}"
    );
}

#[tokio::test]
async fn workflow_secrets_reach_command_and_config_acp_agents_with_explicit_overrides() {
    for config_launch in [false, true] {
        let dir = RunDir::new("acp-workflow-secrets");
        let agent = scripted_agent(&dir);
        let record = dir.path().join("env.json");
        let mut graph = with_env(agent_graph(&agent), &[
            ("ACP_MODE", "tools"),
            ("ACP_ENV_RECORD", record.to_str().expect("utf-8")),
            ("ACP_ENV_RECORD_KEYS", "AGENT_KEY"),
        ]);
        let config = node_config(&mut graph, "a");
        config["env"] = json!({ "AGENT_KEY": { "$secret": "WORKFLOW_KEY" } });
        if config_launch {
            config["acp"] = json!({
                "config": {"command":"python3", "args":[agent], "env":{"AGENT_KEY":{"$secret":"OVERRIDE_KEY"}}},
            });
        }
        let secrets = MapSecrets::from_pairs(&[
            ("WORKFLOW_KEY", "workflow-secret-value"),
            ("OVERRIDE_KEY", "override-secret-value"),
        ]);
        let report = run(&dir, graph, secrets).await;
        assert_eq!(
            report.status,
            RunStatus::Success,
            "{:?}",
            report.state.errors()
        );
        let seen: Value =
            serde_json::from_str(&fs::read_to_string(record).expect("record")).expect("json");
        let expected = if config_launch {
            "override-secret-value"
        } else {
            "workflow-secret-value"
        };
        assert_eq!(seen, json!({"AGENT_KEY": expected}));
        let logs = log_lines(&report);
        assert!(logs.iter().any(|line| line == "AGENT_KEY=***"), "{logs:?}");
        assert!(!format!("{logs:?}").contains("secret-value"));
    }
}

/// Two ACP nodes on one `full` thread, each naming its agent.
fn thread_graph(first: &Path, second: &Path) -> Graph {
    lower(&format!(
        r#"digraph T {{
        graph [goal="Greet", backend="acp"]
        start [shape=Mdiamond]
        exit [shape=Msquare]
        a [prompt="First", fidelity="full", thread_id="t", acp.command="python3 {}"]
        b [prompt="Second", fidelity="full", thread_id="t", acp.command="python3 {}"]
        start -> a -> b -> exit
    }}"#,
        first.display(),
        second.display()
    ))
}

fn of_kind(report: &ExecutionReport, kind: &str) -> Vec<Value> {
    customs(report)
        .into_iter()
        .filter(|value| value["kind"] == kind)
        .collect()
}

/// The session a node's turn ran in, from the scripted agent's answer.
fn session_of_turn(report: &ExecutionReport, node: &str) -> String {
    output_of(report, node)["text"]
        .as_str()
        .and_then(|text| text.strip_prefix("turn in "))
        .unwrap_or_else(|| panic!("{node} answered: {}", output_of(report, node)))
        .to_owned()
}

/// A later node on the thread running the same agent resumes the session
/// the first one opened: `session/resume` with that session and the
/// workspace, the turn runs in it, the thread event says it was reused,
/// and both nodes record the session the thread keeps. A session the agent
/// says is still held is asked for again until it is let go.
#[tokio::test]
async fn a_later_node_on_a_full_thread_resumes_the_acp_session() {
    let dir = RunDir::new("acp-thread-resume");
    let agent = scripted_agent(&dir);
    let resumed = dir.path().join("resume.json");
    let opened = dir.path().join("new.json");
    let graph = with_env(thread_graph(&agent, &agent), &[
        ("ACP_MODE", "resume"),
        ("ACP_RESUMABLE", "1"),
        ("ACP_RESUME_HELD", "1"),
        ("ACP_RESUME_PARAMS", resumed.to_str().expect("utf-8")),
        ("ACP_SESSION_NEW_PARAMS", opened.to_str().expect("utf-8")),
    ]);
    let report = run(&dir, graph, MapSecrets::empty()).await;
    assert_eq!(
        report.status,
        RunStatus::Success,
        "{:?}",
        report.state.errors()
    );
    let first = session_of_turn(&report, "a");
    assert_eq!(session_of_turn(&report, "b"), first);
    let params: Value =
        serde_json::from_str(&fs::read_to_string(&resumed).expect("b resumed")).expect("json");
    let new: Value =
        serde_json::from_str(&fs::read_to_string(&opened).expect("a opened")).expect("json");
    assert_eq!(params["sessionId"], json!(first));
    assert_eq!(
        params["cwd"], new["cwd"],
        "resumed where the session was opened"
    );

    let threads = of_kind(&report, "attractor.thread");
    let reused: Vec<(&str, bool, &str)> = threads
        .iter()
        .map(|t| {
            (
                t["node"].as_str().unwrap_or("?"),
                t["reused"].as_bool().unwrap_or(false),
                t["fidelity"].as_str().unwrap_or("?"),
            )
        })
        .collect();
    assert_eq!(reused, [("a", false, "full"), ("b", true, "full")]);
    let kept: Vec<Value> = of_kind(&report, "attractor.thread.acp_session")
        .iter()
        .map(|e| json!([e["node"], e["thread"], e["session"]]))
        .collect();
    // Each node claims the thread before it opens a session: `a`, with
    // nothing to resume, records the loss; `b` records the session it
    // resumes as untouched, records it held when the agent first says so,
    // then the loss once it is open and before its first prompt. Each then
    // records the session it keeps.
    assert_eq!(kept, [
        json!(["a", "t", null]),
        json!(["a", "t", first]),
        json!(["b", "t", first]),
        json!(["b", "t", first]),
        json!(["b", "t", null]),
        json!(["b", "t", first]),
    ]);
    let records = of_kind(&report, "attractor.thread.acp_session");
    assert_eq!(records[2]["untouched"], json!(true), "{}", records[2]);
    assert_eq!(records[2]["held"], json!(false), "{}", records[2]);
    assert_eq!(records[3]["held"], json!(true), "{}", records[3]);
    let logs = log_lines(&report);
    assert!(
        logs.iter().any(|line| line.contains("is still held")),
        "{logs:?}"
    );
}

/// An agent that does not advertise `session/resume`, or refuses the
/// session, gives the later node a new session; the node says so and reads
/// `full` as `summary:high`, as after any lost conversation.
#[tokio::test]
async fn an_agent_that_cannot_resume_gives_a_new_session_from_the_preamble() {
    for (resumable, refuse, said) in [
        ("0", "0", "does not advertise `session/resume`"),
        ("1", "1", "could not resume session"),
    ] {
        let dir = RunDir::new("acp-thread-no-resume");
        let agent = scripted_agent(&dir);
        let graph = with_env(thread_graph(&agent, &agent), &[
            ("ACP_MODE", "resume"),
            ("ACP_RESUMABLE", resumable),
            ("ACP_RESUME_REFUSE", refuse),
        ]);
        let report = run(&dir, graph, MapSecrets::empty()).await;
        assert_eq!(
            report.status,
            RunStatus::Success,
            "{:?}",
            report.state.errors()
        );
        assert_ne!(session_of_turn(&report, "b"), session_of_turn(&report, "a"));
        let logs = log_lines(&report);
        assert!(logs.iter().any(|line| line.contains(said)), "{logs:?}");
        let b = of_kind(&report, "attractor.thread")
            .into_iter()
            .find(|t| t["node"] == "b")
            .expect("b's thread");
        assert_eq!(b["reused"], false);
        assert_eq!(b["fidelity"], "summary:high");
        assert_eq!(b["fidelity_source"], "resume");
    }
}

/// What a later node on the thread is sent when it names its message in the
/// context: `ask` stands where a human gate would, and sets the text.
async fn prompts_with_a_message(name: &str, resumable: &str, message: &Value) -> Vec<String> {
    let dir = RunDir::new(name);
    let agent = scripted_agent(&dir);
    let log = dir.path().join("prompts.jsonl");
    let updates = dir.path().join("updates.json");
    let answer = json!({ "context_updates": { "human.gate.text": message } });
    fs::write(&updates, answer.to_string()).expect("write the answer");
    let graph = with_env(
        lower(&format!(
            r#"digraph T {{
            graph [goal="Greet", backend="acp", acp.command="python3 {agent}"]
            node [fidelity="full", thread_id="t"]
            start [shape=Mdiamond]
            exit [shape=Msquare]
            a [prompt="Rules", prompt_source="context.human.gate.text"]
            ask [shape=parallelogram, script="cat {updates}", output_schema="routing"]
            b [prompt="Rules", prompt_source="context.human.gate.text"]
            c [prompt="Plain"]
            start -> a -> ask -> b -> c -> exit
        }}"#,
            agent = agent.display(),
            updates = updates.display(),
        )),
        &[
            ("ACP_MODE", "resume"),
            ("ACP_RESUMABLE", resumable),
            ("ACP_PROMPT_LOG", log.to_str().expect("utf-8")),
        ],
    );
    let report = run(&dir, graph, MapSecrets::empty()).await;
    assert_eq!(
        report.status,
        RunStatus::Success,
        "{:?}",
        report.state.errors()
    );
    fs::read_to_string(&log)
        .expect("the agent was prompted")
        .lines()
        .map(|line| serde_json::from_str(line).expect("a JSON string"))
        .collect()
}

/// A node with a `prompt_source` that continues the thread's conversation
/// sends the text exactly, with nothing around it. Before the key holds
/// anything the node sends its prompt, and a node without the attribute is
/// sent its own prompt whatever the key holds.
#[tokio::test]
async fn a_continued_conversation_is_sent_the_context_text_alone() {
    let text = "  Approve it: \"ship\" {{ goal }}\n\n/not-a-rule $skill\n";
    let prompts = prompts_with_a_message("acp-prompt-source", "1", &json!(text)).await;
    assert_eq!(prompts, ["Rules", text, "Plain"]);
}

/// A new conversation has not seen the instructions, so the text follows
/// them: the preamble, the prompt, the text.
#[tokio::test]
async fn a_new_conversation_is_sent_the_prompt_and_the_context_text() {
    let prompts = prompts_with_a_message("acp-prompt-source-new", "0", &json!("Ship it")).await;
    assert_eq!(prompts.len(), 3, "{prompts:?}");
    assert_eq!(prompts[0], "Rules");
    let preamble = prompts[1]
        .strip_suffix("Rules\n\nShip it")
        .unwrap_or_else(|| panic!("prompt, then text: {}", prompts[1]));
    assert!(!preamble.is_empty(), "a summary comes first");
}

/// A key that holds nothing to say leaves the node its prompt, and a value
/// that is not text is sent as JSON.
#[tokio::test]
async fn a_blank_context_text_leaves_the_prompt() {
    let blank = prompts_with_a_message("acp-prompt-source-blank", "1", &json!(" \n")).await;
    assert_eq!(blank, ["Rules", "Rules", "Plain"]);
    let value = prompts_with_a_message("acp-prompt-source-json", "1", &json!({"n": 1})).await;
    assert_eq!(value, ["Rules", r#"{"n":1}"#, "Plain"]);
}

/// A text too large to keep inline, which the context stores by reference,
/// is sent whole.
#[tokio::test]
async fn a_large_context_text_is_sent_whole() {
    let text = "long task ".repeat(12_000);
    let prompts = prompts_with_a_message("acp-prompt-source-large", "1", &json!(text)).await;
    assert_eq!(prompts.len(), 3);
    assert!(prompts[1] == text, "sent {} bytes", prompts[1].len());
}

/// The native backend follows the same rule on a retained conversation.
#[tokio::test]
async fn a_retained_native_conversation_is_sent_the_context_text_alone() {
    let dir = RunDir::new("native-prompt-source");
    let updates = dir.path().join("updates.json");
    fs::write(&updates, r#"{"context_updates":{"next":"Ship it"}}"#).expect("write the answer");
    let (client, provider) = scripted_client(vec![
        ScriptedCall::response(text_response("one")),
        ScriptedCall::response(text_response("two")),
    ]);
    let graph = lower(&format!(
        r#"digraph T {{
        graph [goal="Greet", default_model="test/model", backend="api"]
        node [fidelity="full", thread_id="t"]
        start [shape=Mdiamond]
        exit [shape=Msquare]
        a [prompt="The rules", prompt_source="next"]
        ask [shape=parallelogram, script="cat {}", output_schema="routing"]
        b [prompt="The rules", prompt_source="next"]
        start -> a -> ask -> b -> exit
    }}"#,
        updates.display()
    ));
    let report = runtime(&dir, MapSecrets::empty())
        .capability(PebbleClient(client))
        .run(graph)
        .await
        .expect("replay is byte-identical");
    assert_eq!(
        report.status,
        RunStatus::Success,
        "{:?}",
        report.state.errors()
    );
    let requests = provider.requests();
    let last = serde_json::to_string(&requests[1]).expect("a request serializes");
    assert_eq!(last.matches("The rules").count(), 1, "{last}");
    assert_eq!(last.matches("Ship it").count(), 1, "{last}");
}

/// A node running another agent than the one holding the thread's session
/// starts a new session and does not try to resume the other agent's: the
/// conversation is lost to it, so it reads `full` as `summary:high` and
/// starts from the preamble.
#[tokio::test]
async fn another_agent_on_the_thread_starts_a_new_session() {
    let dir = RunDir::new("acp-thread-other-agent");
    let first = scripted_agent(&dir);
    let second = scripted_agent_named(&dir, "other_acp_agent.py");
    let resumed = dir.path().join("resume.json");
    let graph = with_env(thread_graph(&first, &second), &[
        ("ACP_MODE", "resume"),
        ("ACP_RESUMABLE", "1"),
        ("ACP_RESUME_PARAMS", resumed.to_str().expect("utf-8")),
    ]);
    let report = run(&dir, graph, MapSecrets::empty()).await;
    assert_eq!(
        report.status,
        RunStatus::Success,
        "{:?}",
        report.state.errors()
    );
    assert!(!resumed.exists(), "b must not resume a's session");
    assert_ne!(session_of_turn(&report, "b"), session_of_turn(&report, "a"));
    let logs = log_lines(&report);
    assert!(
        logs.iter()
            .any(|line| line.contains("was kept by") && line.contains("starts a new session")),
        "{logs:?}"
    );
    let b = of_kind(&report, "attractor.thread")
        .into_iter()
        .find(|t| t["node"] == "b")
        .expect("b's thread");
    assert_eq!(b["reused"], false);
    assert_eq!(b["fidelity"], "summary:high");
    assert_eq!(b["fidelity_source"], "resume");
}

/// A node that fails before its session opens loses the thread like any
/// failed node, whether its command does not parse or its session never
/// opens: a failure-routed node running the agent that holds the thread's
/// session starts a new one from the preamble, and the failed node records
/// the loss for a restarted run.
#[tokio::test]
async fn a_node_that_cannot_open_its_session_loses_the_thread() {
    for (broken, class, agent_known) in [
        ("a secret the run cannot supply", "secret_unavailable", true),
        ("a command that does not parse", "acp_unconfigured", false),
    ] {
        let dir = RunDir::new("acp-thread-open-failure");
        let agent = scripted_agent(&dir);
        let resumed = dir.path().join("resume.json");
        let mut graph = with_env(
            lower(&format!(
                r#"digraph T {{
                graph [goal="Greet", backend="acp", acp.command="python3 {}"]
                start [shape=Mdiamond]
                exit [shape=Msquare]
                a [prompt="First", fidelity="full", thread_id="t"]
                b [prompt="Second", fidelity="full", thread_id="t", on_failure="route"]
                c [prompt="Third", fidelity="full", thread_id="t"]
                start -> a -> b -> c -> exit
            }}"#,
                agent.display()
            )),
            &[
                ("ACP_MODE", "resume"),
                ("ACP_RESUMABLE", "1"),
                ("ACP_RESUME_PARAMS", resumed.to_str().expect("utf-8")),
            ],
        );
        let script = agent.to_str().expect("utf-8");
        node_config(&mut graph, "b")["acp"] = if agent_known {
            json!({ "config": {
                "command": "python3",
                "args": [script],
                "env": { "AGENT_KEY": { "$secret": "NOT_THERE" } },
            }})
        } else {
            json!({ "config": { "command": "python3", "args": script } })
        };
        let report = run(&dir, graph, MapSecrets::empty()).await;
        assert_eq!(
            status_of(&report, "b").as_deref(),
            Some("failure"),
            "{broken}"
        );
        assert_eq!(
            output_of(&report, "b")["failure_class"],
            json!(class),
            "{broken}"
        );
        assert!(!resumed.exists(), "{broken}: c must not resume a's session");
        let first = session_of_turn(&report, "a");
        assert_ne!(session_of_turn(&report, "c"), first, "{broken}");
        let c = of_kind(&report, "attractor.thread")
            .into_iter()
            .find(|t| t["node"] == "c")
            .expect("c's thread");
        assert_eq!(c["reused"], false, "{broken}");
        assert_eq!(c["fidelity"], "summary:high", "{broken}");
        let kept: Vec<Value> = of_kind(&report, "attractor.thread.acp_session")
            .iter()
            .map(|e| json!([e["node"], e["session"]]))
            .collect();
        // `b` claims the session it would resume as untouched, then
        // records the loss when it fails to open it; a command that does not
        // parse fails before the claim, and the wrapper records the loss.
        let b: &[Value] = if agent_known {
            &[json!(["b", first]), json!(["b", null])]
        } else {
            &[json!(["b", null])]
        };
        let expected: Vec<Value> = [json!(["a", null]), json!(["a", first])]
            .into_iter()
            .chain(b.iter().cloned())
            .chain([json!(["c", null])])
            .collect();
        assert_eq!(kept[..expected.len()], expected[..], "{broken}");
        assert_eq!(kept[expected.len()][0], "c", "{broken}");
    }
}

/// A run that crashes while a node holds the thread's session resumes from
/// its log without resuming that session: the node recorded the loss before
/// it touched the session, so the redispatched node starts a new session
/// from the preamble instead of prompting a conversation the crashed one
/// may already have moved.
#[tokio::test]
async fn a_run_resumed_after_a_crash_mid_node_does_not_resume_the_session() {
    let dir = RunDir::new("acp-thread-crash");
    let agent = scripted_agent(&dir);
    let resumed = dir.path().join("resume.json");
    let graph = with_env(thread_graph(&agent, &agent), &[
        ("ACP_MODE", "resume"),
        ("ACP_RESUMABLE", "1"),
        ("ACP_RESUME_PARAMS", resumed.to_str().expect("utf-8")),
    ]);
    let report = run(&dir, graph.clone(), MapSecrets::empty()).await;
    assert_eq!(report.status, RunStatus::Success);
    let first = session_of_turn(&report, "a");

    // The log as a crash would leave it: cut at `b`'s first exchange with
    // its agent, once it is already talking to it.
    let log = &report.state.log;
    let cut = log
        .records()
        .iter()
        .position(|record| {
            matches!(&record.event, Event::StepProgressRecorded {
                ev: StepEvent::Custom(value), ..
            } if value["kind"] == ENVELOPE_KIND && value["node"] == "b")
        })
        .expect("b talks to its agent");
    let truncated = EventLog::try_from_records(log.version(), log.records()[..=cut].to_vec())
        .expect("a prefix of the log");
    fs::remove_file(&resumed).expect("the first run's b resumed");

    let (driver, info) = runtime(&dir, MapSecrets::empty())
        .resume_driver(graph, truncated)
        .expect("resumes");
    assert!(!info.redispatched.is_empty(), "b runs again");
    let report = driver.run().await;
    assert_eq!(
        report.status,
        RunStatus::Success,
        "{:?}",
        report.state.errors()
    );
    assert!(
        !resumed.exists(),
        "the resumed b must not resume a's session"
    );
    assert_ne!(session_of_turn(&report, "b"), first);
    let b = of_kind(&report, "attractor.thread")
        .into_iter()
        .rfind(|t| t["node"] == "b")
        .expect("b's thread");
    assert_eq!(b["reused"], false);
    assert_eq!(b["fidelity"], "summary:high");
}

/// Waiting for a session the agent still holds counts against the node's
/// timeout: a node whose timeout runs out while the session is held fails
/// as a turn that outlives it does, well before the minute a held session
/// is otherwise waited for.
#[tokio::test]
async fn a_held_session_is_waited_for_no_longer_than_the_nodes_timeout() {
    let dir = RunDir::new("acp-thread-held-timeout");
    let agent = scripted_agent(&dir);
    let graph = with_env(
        lower(&format!(
            r#"digraph T {{
            graph [goal="Greet", backend="acp", acp.command="python3 {}"]
            start [shape=Mdiamond]
            exit [shape=Msquare]
            a [prompt="First", fidelity="full", thread_id="t"]
            b [prompt="Second", fidelity="full", thread_id="t", timeout="3s",
               max_retries=0, on_failure="exit"]
            start -> a -> b -> exit
        }}"#,
            agent.display()
        )),
        &[
            ("ACP_MODE", "resume"),
            ("ACP_RESUMABLE", "1"),
            ("ACP_RESUME_HELD", "1000"),
        ],
    );
    let started = Instant::now();
    let report = run(&dir, graph, MapSecrets::empty()).await;
    let took = started.elapsed();
    assert_eq!(status_of(&report, "b").as_deref(), Some("failure"));
    let output = output_of(&report, "b");
    assert_eq!(
        output["failure_class"],
        json!("retry_requested"),
        "{output}"
    );
    assert!(
        output["failure_reason"].as_str().is_some_and(
            |reason| reason.contains("still held") && reason.contains("timeout ran out")
        ),
        "{output}"
    );
    assert!(
        took < Duration::from_secs(20),
        "b waited past its timeout: {took:?}"
    );
}

/// A run store that cannot write: every acknowledged record fails.
struct RefusingStore;

#[async_trait::async_trait]
impl EventObserver for RefusingStore {
    fn on_record(&self, _record: &EventRecord, _recorded_at: u64, _state: &EngineState) {}

    async fn durable(&self, _seq: u64) -> Result<(), ObserveError> {
        Err(ObserveError::new("refusing-store", "the write failed"))
    }
}

/// A node on a `full` thread opens its session only once the run's stores
/// have written that the thread is taken: when they cannot, the node fails
/// before it starts its agent, so no conversation moves that a resumed
/// run's log would still name.
#[tokio::test]
async fn a_thread_the_stores_cannot_record_as_taken_fails_the_node_before_its_session_opens() {
    let dir = RunDir::new("acp-thread-claim-not-durable");
    let agent = scripted_agent(&dir);
    let initialize = dir.path().join("initialize.json");
    let graph = with_env(
        lower(&format!(
            r#"digraph T {{
            graph [goal="Greet", backend="acp", acp.command="python3 {}"]
            start [shape=Mdiamond]
            exit [shape=Msquare]
            a [prompt="First", fidelity="full", thread_id="t", max_retries=0,
               on_failure="exit"]
            start -> a -> exit
        }}"#,
            agent.display()
        )),
        &[
            ("ACP_MODE", "resume"),
            ("ACP_RESUMABLE", "1"),
            ("ACP_INITIALIZE_PARAMS", initialize.to_str().expect("utf-8")),
        ],
    );
    let report = runtime(&dir, MapSecrets::empty())
        .observe(Arc::new(RefusingStore))
        .run(graph)
        .await
        .expect("replay is byte-identical");
    assert_eq!(status_of(&report, "a").as_deref(), Some("failure"));
    let output = output_of(&report, "a");
    assert_eq!(
        output["failure_class"],
        json!("retry_requested"),
        "{output}"
    );
    assert!(
        output["failure_reason"]
            .as_str()
            .is_some_and(|reason| reason.contains("could not be recorded as taken")),
        "{output}"
    );
    assert!(!initialize.exists(), "the agent was started");
}

/// Every request that opens the session waits within the node's timeout:
/// an agent that never answers `initialize`, or the `session/resume` of a
/// later node, is terminated and the node fails as a turn that outlives
/// the timeout does.
#[tokio::test]
async fn an_agent_that_never_answers_an_opening_request_fails_within_the_nodes_timeout() {
    for (silent_on, node) in [("initialize", "a"), ("session/resume", "b")] {
        let dir = RunDir::new("acp-opening-timeout");
        let agent = scripted_agent(&dir);
        let graph = with_env(
            lower(&format!(
                r#"digraph T {{
                graph [goal="Greet", backend="acp", acp.command="python3 {}"]
                start [shape=Mdiamond]
                exit [shape=Msquare]
                a [prompt="First", fidelity="full", thread_id="t", timeout="2s",
                   max_retries=0, on_failure="exit"]
                b [prompt="Second", fidelity="full", thread_id="t", timeout="2s",
                   max_retries=0, on_failure="exit"]
                start -> a -> b -> exit
            }}"#,
                agent.display()
            )),
            &[
                ("ACP_MODE", "resume"),
                ("ACP_RESUMABLE", "1"),
                ("ACP_SILENT_ON", silent_on),
            ],
        );
        let started = Instant::now();
        let report = run(&dir, graph, MapSecrets::empty()).await;
        let took = started.elapsed();
        assert_eq!(
            status_of(&report, node).as_deref(),
            Some("failure"),
            "{silent_on}"
        );
        let output = output_of(&report, node);
        assert_eq!(
            output["failure_class"],
            json!("retry_requested"),
            "{output}"
        );
        assert!(
            output["failure_reason"]
                .as_str()
                .is_some_and(|reason| reason.contains("outlived the node's timeout")),
            "{silent_on}: {output}"
        );
        assert!(
            took < Duration::from_secs(20),
            "{silent_on}: {node} outlived its timeout: {took:?}"
        );
    }
}

/// Holds every spawn forever, as a spawn layer that never resolves the
/// process's credentials would. The graph it serves starts no process but
/// its agent.
struct StalledSpawn;

#[async_trait::async_trait]
impl SpawnEnv for StalledSpawn {
    async fn apply(
        &self,
        _target: SpawnTarget,
        _env: &mut BTreeMap<SmolStr, SmolStr>,
    ) -> Result<(), EnvError> {
        future::pending::<()>().await;
        Ok(())
    }
}

struct StallingLayer(Arc<dyn Executor>);

#[async_trait::async_trait]
impl Executor for StallingLayer {
    async fn acquire(
        &self,
        scope: &ScopeSpec,
        ctx: &AcquireContext,
    ) -> Result<EnvHandle, EnvError> {
        let handle = self.0.acquire(scope, ctx).await?;
        Ok(handle.with_spawn_env(Arc::new(StalledSpawn)))
    }

    async fn release(&self, handle: EnvHandle, outcome: ScopeOutcome) -> ReleaseReport {
        self.0.release(handle, outcome).await
    }
}

/// Starting the agent counts against the node's timeout: a spawn layer that
/// never finishes fails the node as a turn that outlives the timeout does,
/// and no agent starts.
#[tokio::test]
async fn a_spawn_that_never_finishes_fails_within_the_nodes_timeout() {
    let dir = RunDir::new("acp-spawn-timeout");
    let agent = scripted_agent(&dir);
    let initialize = dir.path().join("initialize.json");
    let graph = with_env(
        lower(&format!(
            r#"digraph T {{
            graph [goal="Greet", backend="acp", acp.command="python3 {}"]
            start [shape=Mdiamond]
            exit [shape=Msquare]
            a [prompt="First", fidelity="full", thread_id="t", timeout="2s",
               max_retries=0, on_failure="exit"]
            start -> a -> exit
        }}"#,
            agent.display()
        )),
        &[
            ("ACP_MODE", "resume"),
            ("ACP_INITIALIZE_PARAMS", initialize.to_str().expect("utf-8")),
        ],
    );
    let started = Instant::now();
    let report = runtime(&dir, MapSecrets::empty())
        .executor_layer(|inner| Arc::new(StallingLayer(inner)))
        .run(graph)
        .await
        .expect("replay is byte-identical");
    let took = started.elapsed();
    assert_eq!(status_of(&report, "a").as_deref(), Some("failure"));
    let output = output_of(&report, "a");
    assert_eq!(
        output["failure_class"],
        json!("retry_requested"),
        "{output}"
    );
    assert!(
        output["failure_reason"]
            .as_str()
            .is_some_and(|reason| reason.contains("outlived the node's timeout")),
        "{output}"
    );
    assert!(!initialize.exists(), "the agent was started");
    assert!(
        took < Duration::from_secs(20),
        "a outlived its timeout: {took:?}"
    );
}

/// A node that kept its session and crashed before it finished runs again
/// from the log: the session it recorded already holds its turns, so the
/// re-run node does not resume it but starts a new session from the
/// preamble. The record names the agent as its program and arguments.
#[tokio::test]
async fn a_node_rerun_after_keeping_its_session_does_not_resume_it() {
    let dir = RunDir::new("acp-thread-crash-after-keep");
    let agent = scripted_agent(&dir);
    let resumed = dir.path().join("resume.json");
    let graph = with_env(thread_graph(&agent, &agent), &[
        ("ACP_MODE", "resume"),
        ("ACP_RESUMABLE", "1"),
        ("ACP_RESUME_PARAMS", resumed.to_str().expect("utf-8")),
    ]);
    let report = run(&dir, graph.clone(), MapSecrets::empty()).await;
    assert_eq!(report.status, RunStatus::Success);
    let kept = of_kind(&report, "attractor.thread.acp_session");

    // The log as a crash would leave it: `b` recorded the session it keeps,
    // then the worker died before `b` finished.
    let log = &report.state.log;
    let cut = log
        .records()
        .iter()
        .position(|record| {
            matches!(&record.event, Event::StepProgressRecorded {
                ev: StepEvent::Custom(value), ..
            } if value["kind"] == "attractor.thread.acp_session"
                && value["node"] == "b"
                && value["session"].is_string()
                && value["untouched"] != json!(true))
        })
        .expect("b keeps its session");
    let truncated = EventLog::try_from_records(log.version(), log.records()[..=cut].to_vec())
        .expect("a prefix of the log");
    fs::remove_file(&resumed).expect("the first run's b resumed");

    let (driver, info) = runtime(&dir, MapSecrets::empty())
        .resume_driver(graph, truncated)
        .expect("resumes");
    assert!(!info.redispatched.is_empty(), "b runs again");
    let report = driver.run().await;
    assert_eq!(
        report.status,
        RunStatus::Success,
        "{:?}",
        report.state.errors()
    );
    assert!(!resumed.exists(), "the re-run b must not resume a session");
    let b = of_kind(&report, "attractor.thread")
        .into_iter()
        .rfind(|t| t["node"] == "b")
        .expect("b's thread");
    assert_eq!(b["reused"], false);
    assert_eq!(b["fidelity"], "summary:high");
    assert_eq!(
        kept[1]["agent"],
        json!(["python3", agent.to_str().expect("utf-8")])
    );
}

/// A thread used by both backends: a node continues only the conversation
/// its own backend holds, and only when no node of the other backend has
/// used the thread since. Otherwise it reads `full` as `summary:high`.
#[tokio::test]
async fn a_thread_shared_by_both_backends_continues_only_its_own_conversation() {
    let dir = RunDir::new("acp-thread-mixed-backends");
    let agent = scripted_agent(&dir);
    let resumed = dir.path().join("resume.json");
    let (client, _provider) = scripted_client(vec![
        ScriptedCall::response(text_response("native one")),
        ScriptedCall::response(text_response("native two")),
    ]);
    let graph = with_env(
        lower(&format!(
            r#"digraph T {{
            graph [goal="Greet", default_model="test/model", acp.command="python3 {}"]
            start [shape=Mdiamond]
            exit [shape=Msquare]
            n1 [prompt="One", fidelity="full", thread_id="t", backend="api"]
            a [prompt="Two", fidelity="full", thread_id="t", backend="acp"]
            n2 [prompt="Three", fidelity="full", thread_id="t", backend="api"]
            c [prompt="Four", fidelity="full", thread_id="t", backend="acp"]
            start -> n1 -> a -> n2 -> c -> exit
        }}"#,
            agent.display()
        )),
        &[
            ("ACP_MODE", "resume"),
            ("ACP_RESUMABLE", "1"),
            ("ACP_RESUME_PARAMS", resumed.to_str().expect("utf-8")),
        ],
    );
    let report = runtime(&dir, MapSecrets::empty())
        .capability(PebbleClient(client))
        .run(graph)
        .await
        .expect("replay is byte-identical");
    assert_eq!(
        report.status,
        RunStatus::Success,
        "{:?}",
        report.state.errors()
    );
    let threads = of_kind(&report, "attractor.thread");
    let thread = |node: &str| {
        threads
            .iter()
            .rfind(|t| t["node"] == node)
            .unwrap_or_else(|| panic!("{node}'s thread"))
            .clone()
    };
    for node in ["a", "n2", "c"] {
        let t = thread(node);
        assert_eq!(t["reused"], false, "{node}: {t}");
        assert_eq!(t["fidelity"], "summary:high", "{node}: {t}");
    }
    assert!(!resumed.exists(), "c must not resume a's session");
}

/// A cancel while the node opens its session stops it there: the node is
/// cancelled at once, not forced down once the driver's grace runs out.
#[tokio::test]
async fn a_cancel_while_the_session_opens_cancels_the_node() {
    let dir = RunDir::new("acp-open-cancel");
    let agent = scripted_agent(&dir);
    let initialize = dir.path().join("initialize.json");
    let graph = with_env(
        lower(&format!(
            r#"digraph T {{
            graph [goal="Greet", backend="acp", acp.command="python3 {}"]
            start [shape=Mdiamond]
            exit [shape=Msquare]
            a [prompt="First", fidelity="full", thread_id="t"]
            start -> a -> exit
        }}"#,
            agent.display()
        )),
        &[
            ("ACP_MODE", "resume"),
            ("ACP_SILENT_ON", "session/new"),
            ("ACP_INITIALIZE_PARAMS", initialize.to_str().expect("utf-8")),
        ],
    );
    let driver = runtime(&dir, MapSecrets::empty()).driver(graph);
    let handle = driver.handle();
    let run = tokio::spawn(driver.run());
    let waited = Instant::now();
    while !initialize.exists() {
        assert!(
            waited.elapsed() < Duration::from_secs(20),
            "the agent never started"
        );
        sleep(Duration::from_millis(20)).await;
    }
    handle.cancel(CancelScopeId::ROOT).await;
    let cancelled = Instant::now();
    let report = timeout(Duration::from_secs(20), run)
        .await
        .expect("the run ends")
        .expect("the driver finishes");
    let took = cancelled.elapsed();
    let output = output_of(&report, "a");
    assert_eq!(
        status_of(&report, "a").as_deref(),
        Some("cancelled"),
        "{output}"
    );
    assert!(
        output.get("cancel_escalation").is_none(),
        "the node was forced down: {output}"
    );
    assert!(took < Duration::from_secs(5), "the cancel took {took:?}");
}

/// An ACP node that fails loses the thread for the native backend too: the
/// native node after it does not continue the conversation from before the
/// failed node's turns, but reads `full` as `summary:high`.
#[tokio::test]
async fn a_failed_acp_node_loses_the_thread_for_a_native_node_after_it() {
    let dir = RunDir::new("acp-thread-failed-mixed");
    let (client, _provider) = scripted_client(vec![
        ScriptedCall::response(text_response("native one")),
        ScriptedCall::response(text_response("native two")),
    ]);
    let missing = dir.path().join("missing_agent.py");
    let graph = lower(&format!(
        r#"digraph T {{
        graph [goal="Greet", default_model="test/model"]
        start [shape=Mdiamond]
        exit [shape=Msquare]
        n1 [prompt="One", fidelity="full", thread_id="t", backend="api"]
        a [prompt="Two", fidelity="full", thread_id="t", backend="acp",
           acp.command="python3 {}", max_retries=0, on_failure="succeed"]
        n2 [prompt="Three", fidelity="full", thread_id="t", backend="api"]
        start -> n1 -> a -> n2 -> exit
    }}"#,
        missing.display()
    ));
    let report = runtime(&dir, MapSecrets::empty())
        .capability(PebbleClient(client))
        .run(graph)
        .await
        .expect("replay is byte-identical");
    let lost = of_kind(&report, "attractor.thread.acp_session")
        .into_iter()
        .rfind(|t| t["node"] == "a")
        .expect("a's record");
    assert!(lost["session"].is_null(), "a failed: {lost}");
    let n2 = of_kind(&report, "attractor.thread")
        .into_iter()
        .rfind(|t| t["node"] == "n2")
        .expect("n2's thread");
    assert_eq!(n2["reused"], false, "{n2}");
    assert_eq!(n2["fidelity"], "summary:high", "{n2}");
}

/// In a run recovered from storage, a thread the run's sessions and the
/// execution's log have no record of may have been used by work an earlier
/// process ran, so its first node reads `full` as `summary:high`; the next
/// node on it continues what that node left in this process, on either
/// backend.
#[tokio::test]
async fn a_recovered_run_starts_an_unrecorded_thread_from_a_summary_then_continues_it() {
    let dir = RunDir::new("acp-thread-recovered");
    let agent = scripted_agent(&dir);
    let resumed = dir.path().join("resume.json");
    let (client, _provider) = scripted_client(vec![
        ScriptedCall::response(text_response("native one")),
        ScriptedCall::response(text_response("native two")),
    ]);
    let graph = with_env(
        lower(&format!(
            r#"digraph T {{
            graph [goal="Greet", default_model="test/model", acp.command="python3 {}"]
            start [shape=Mdiamond]
            exit [shape=Msquare]
            n1 [prompt="One", fidelity="full", thread_id="native", backend="api"]
            n2 [prompt="Two", fidelity="full", thread_id="native", backend="api"]
            a [prompt="Three", fidelity="full", thread_id="acp", backend="acp"]
            b [prompt="Four", fidelity="full", thread_id="acp", backend="acp"]
            start -> n1 -> n2 -> a -> b -> exit
        }}"#,
            agent.display()
        )),
        &[
            ("ACP_MODE", "resume"),
            ("ACP_RESUMABLE", "1"),
            ("ACP_RESUME_PARAMS", resumed.to_str().expect("utf-8")),
        ],
    );
    let report = runtime(&dir, MapSecrets::empty())
        .capability(PebbleClient(client))
        .capability(RecoveredRun)
        .run(graph)
        .await
        .expect("replay is byte-identical");
    assert_eq!(
        report.status,
        RunStatus::Success,
        "{:?}",
        report.state.errors()
    );
    let threads = of_kind(&report, "attractor.thread");
    let thread = |node: &str| {
        threads
            .iter()
            .rfind(|t| t["node"] == node)
            .unwrap_or_else(|| panic!("{node}'s thread"))
            .clone()
    };
    for node in ["n1", "a"] {
        let t = thread(node);
        assert_eq!(t["reused"], false, "{node}: {t}");
        assert_eq!(t["fidelity"], "summary:high", "{node}: {t}");
    }
    for node in ["n2", "b"] {
        let t = thread(node);
        assert_eq!(t["reused"], true, "{node}: {t}");
        assert_eq!(t["fidelity"], "full", "{node}: {t}");
    }
    assert!(resumed.exists(), "b resumes a's session");
}

/// A node that gives up waiting for a session the agent still holds never
/// touched it, so the thread keeps it: the node's retry asks for the same
/// session again instead of starting a new one while the earlier one may
/// still be moving, and the record says the session was left untouched.
#[tokio::test]
async fn a_retry_after_a_held_session_asks_for_it_again() {
    let dir = RunDir::new("acp-thread-held-retry");
    let agent = scripted_agent(&dir);
    let graph = with_env(
        lower(&format!(
            r#"digraph T {{
            graph [goal="Greet", backend="acp", acp.command="python3 {}"]
            start [shape=Mdiamond]
            exit [shape=Msquare]
            a [prompt="First", fidelity="full", thread_id="t"]
            b [prompt="Second", fidelity="full", thread_id="t", timeout="3s",
               max_retries=1, on_failure="exit"]
            start -> a -> b -> exit
        }}"#,
            agent.display()
        )),
        &[
            ("ACP_MODE", "resume"),
            ("ACP_RESUMABLE", "1"),
            ("ACP_RESUME_HELD", "1000"),
        ],
    );
    let report = run(&dir, graph, MapSecrets::empty()).await;
    assert_eq!(
        status_of(&report, "b").as_deref(),
        Some("failure"),
        "{}",
        output_of(&report, "b")
    );
    let first = session_of_turn(&report, "a");
    let records = of_kind(&report, "attractor.thread.acp_session");
    let kept: Vec<_> = records
        .iter()
        .filter(|r| r["node"] == "b" && r["held"] == json!(true) && !r["session"].is_null())
        .collect();
    // The first attempt records it held when the agent first says so, then
    // keeps it held; the retry's claim names it held, and it keeps it held.
    assert_eq!(kept.len(), 4, "each attempt keeps a's session: {records:?}");
    assert!(
        records
            .iter()
            .filter(|r| r["node"] == "b")
            .all(|r| r["session"] == json!(first)),
        "b never records the loss: {records:?}"
    );
    for record in kept {
        assert_eq!(record["session"], json!(first), "{record}");
        assert_eq!(record["untouched"], json!(true), "{record}");
    }
}

/// A session the agent refuses for another reason once it said the session
/// was held may still be held, so the node fails rather than start a new
/// session, and the thread keeps the session for the next node, which asks
/// for it again.
#[tokio::test]
async fn a_refusal_after_a_held_one_fails_the_node_and_keeps_the_session() {
    let dir = RunDir::new("acp-thread-held-then-refused");
    let agent = scripted_agent(&dir);
    let graph = with_env(
        lower(&format!(
            r#"digraph T {{
            graph [goal="Greet", backend="acp", acp.command="python3 {}"]
            start [shape=Mdiamond]
            exit [shape=Msquare]
            a [prompt="First", fidelity="full", thread_id="t"]
            b [prompt="Second", fidelity="full", thread_id="t", max_retries=0,
               on_failure="succeed"]
            c [prompt="Third", fidelity="full", thread_id="t", max_retries=0,
               on_failure="succeed"]
            start -> a -> b -> c -> exit
        }}"#,
            agent.display()
        )),
        &[
            ("ACP_MODE", "resume"),
            ("ACP_RESUMABLE", "1"),
            ("ACP_RESUME_HELD", "1"),
            ("ACP_RESUME_REFUSE", "1"),
        ],
    );
    let report = run(&dir, graph, MapSecrets::empty()).await;
    let first = session_of_turn(&report, "a");
    let records = of_kind(&report, "attractor.thread.acp_session");
    for node in ["b", "c"] {
        let last = records
            .iter()
            .rfind(|r| r["node"] == node)
            .unwrap_or_else(|| panic!("{node}'s record: {records:?}"));
        assert_eq!(last["session"], json!(first), "{node}: {last}");
        assert_eq!(last["untouched"], json!(true), "{node}: {last}");
    }
}

/// The next node remembers that the agent said the thread's session was
/// held: refused for another reason the first time it asks, it fails rather
/// than start a new session, and the thread keeps the session.
#[tokio::test]
async fn the_next_node_after_a_held_session_does_not_start_a_new_one_when_refused() {
    let dir = RunDir::new("acp-thread-held-next-refused");
    let agent = scripted_agent(&dir);
    let mut graph = with_env(
        lower(&format!(
            r#"digraph T {{
            graph [goal="Greet", backend="acp", acp.command="python3 {}"]
            start [shape=Mdiamond]
            exit [shape=Msquare]
            a [prompt="First", fidelity="full", thread_id="t"]
            b [prompt="Second", fidelity="full", thread_id="t", timeout="3s",
               max_retries=0, on_failure="succeed"]
            c [prompt="Third", fidelity="full", thread_id="t", max_retries=0,
               on_failure="succeed"]
            start -> a -> b -> c -> exit
        }}"#,
            agent.display()
        )),
        &[
            ("ACP_MODE", "resume"),
            ("ACP_RESUMABLE", "1"),
            ("ACP_RESUME_HELD", "1000"),
        ],
    );
    let script = agent.to_str().expect("utf-8");
    node_config(&mut graph, "c")["acp"] = json!({ "config": {
        "command": "python3",
        "args": [script],
        "env": { "ACP_RESUME_HELD": "0", "ACP_RESUME_REFUSE": "1" },
    }});
    let report = run(&dir, graph, MapSecrets::empty()).await;
    assert_eq!(
        output_of(&report, "c")["failure_class"],
        json!("retry_requested"),
        "{}",
        output_of(&report, "c")
    );
    let first = session_of_turn(&report, "a");
    let records = of_kind(&report, "attractor.thread.acp_session");
    let c = records
        .iter()
        .rfind(|r| r["node"] == "c")
        .unwrap_or_else(|| panic!("c's record: {records:?}"));
    assert_eq!(c["session"], json!(first), "{c}");
    assert_eq!(c["untouched"], json!(true), "{c}");
}

/// A cancel while the node waits for a held session loses the thread, as
/// any cancelled node does.
#[tokio::test]
async fn a_cancel_during_a_held_wait_loses_the_thread() {
    let dir = RunDir::new("acp-thread-held-cancel");
    let agent = scripted_agent(&dir);
    let resumed = dir.path().join("resume.json");
    let graph = with_env(thread_graph(&agent, &agent), &[
        ("ACP_MODE", "resume"),
        ("ACP_RESUMABLE", "1"),
        ("ACP_RESUME_HELD", "1000"),
        ("ACP_RESUME_PARAMS", resumed.to_str().expect("utf-8")),
    ]);
    let driver = runtime(&dir, MapSecrets::empty()).driver(graph);
    let handle = driver.handle();
    let run = tokio::spawn(driver.run());
    let waited = Instant::now();
    while !resumed.exists() {
        assert!(
            waited.elapsed() < Duration::from_secs(20),
            "b never asked for the session"
        );
        sleep(Duration::from_millis(20)).await;
    }
    handle.cancel(CancelScopeId::ROOT).await;
    let report = timeout(Duration::from_secs(20), run)
        .await
        .expect("the run ends")
        .expect("the driver finishes");
    assert_eq!(status_of(&report, "b").as_deref(), Some("cancelled"));
    let b = of_kind(&report, "attractor.thread.acp_session")
        .into_iter()
        .rfind(|r| r["node"] == "b")
        .expect("b's record");
    assert!(b["session"].is_null(), "{b}");
}

/// A node that fails to open a held session in a way unrelated to the hold
/// (a secret it cannot resolve) still leaves the session on the thread, and
/// the node after it resumes it once the agent lets go.
#[tokio::test]
async fn any_failure_to_open_a_held_session_keeps_it_for_the_next_node() {
    let dir = RunDir::new("acp-thread-held-secret");
    let agent = scripted_agent(&dir);
    let mut graph = with_env(
        lower(&format!(
            r#"digraph T {{
            graph [goal="Greet", backend="acp", acp.command="python3 {}"]
            start [shape=Mdiamond]
            exit [shape=Msquare]
            a [prompt="First", fidelity="full", thread_id="t"]
            b [prompt="Second", fidelity="full", thread_id="t", timeout="3s",
               max_retries=0, on_failure="succeed"]
            c [prompt="Third", fidelity="full", thread_id="t", max_retries=0,
               on_failure="succeed"]
            d [prompt="Fourth", fidelity="full", thread_id="t"]
            start -> a -> b -> c -> d -> exit
        }}"#,
            agent.display()
        )),
        &[
            ("ACP_MODE", "resume"),
            ("ACP_RESUMABLE", "1"),
            ("ACP_RESUME_HELD", "1000"),
        ],
    );
    let script = agent.to_str().expect("utf-8");
    node_config(&mut graph, "c")["acp"] = json!({ "config": {
        "command": "python3",
        "args": [script],
        "env": { "AGENT_KEY": { "$secret": "NOT_THERE" } },
    }});
    node_config(&mut graph, "d")["acp"] = json!({ "config": {
        "command": "python3",
        "args": [script],
        "env": { "ACP_RESUME_HELD": "0" },
    }});
    let report = run(&dir, graph, MapSecrets::empty()).await;
    assert_eq!(
        output_of(&report, "c")["failure_class"],
        json!("secret_unavailable")
    );
    let first = session_of_turn(&report, "a");
    let records = of_kind(&report, "attractor.thread.acp_session");
    let c = records
        .iter()
        .rfind(|r| r["node"] == "c")
        .unwrap_or_else(|| panic!("c's record: {records:?}"));
    assert_eq!(c["session"], json!(first), "{c}");
    assert_eq!(c["untouched"], json!(true), "{c}");
    assert_eq!(status_of(&report, "d").as_deref(), Some("success"));
    assert_eq!(session_of_turn(&report, "d"), first);
}

/// A run store that refuses to write one node's first thread record that
/// `refuses` picks: its claim, the loss it records once its session is
/// open, or the record that its session is held.
struct RefusingClaimOf {
    node:    &'static str,
    refuses: fn(&Value) -> bool,
    claim:   Mutex<Option<u64>>,
}

impl RefusingClaimOf {
    fn new(node: &'static str, refuses: fn(&Value) -> bool) -> Arc<Self> {
        Arc::new(Self {
            node,
            refuses,
            claim: Mutex::new(None),
        })
    }
}

#[async_trait::async_trait]
impl EventObserver for RefusingClaimOf {
    fn on_record(&self, record: &EventRecord, _recorded_at: u64, _state: &EngineState) {
        if let Event::StepProgressRecorded {
            ev: StepEvent::Custom(value),
            ..
        } = &record.event
            && value["kind"] == "attractor.thread.acp_session"
            && value["node"] == self.node
            && (self.refuses)(value)
        {
            let mut claim = self.claim.lock().expect("lock");
            if claim.is_none() {
                *claim = Some(record.seq);
            }
        }
    }

    async fn durable(&self, seq: u64) -> Result<(), ObserveError> {
        if *self.claim.lock().expect("lock") == Some(seq) {
            return Err(ObserveError::new("refusing-claim", "the write failed"));
        }
        Ok(())
    }
}

/// The graph of the held-session tests: `b` gives up on a session the agent
/// still holds, and `c` and `d` follow it on the thread, `d` once the agent
/// lets go.
fn held_graph(dir: &RunDir) -> Graph {
    let agent = scripted_agent(dir);
    let mut graph = with_env(
        lower(&format!(
            r#"digraph T {{
            graph [goal="Greet", backend="acp", acp.command="python3 {}"]
            start [shape=Mdiamond]
            exit [shape=Msquare]
            a [prompt="First", fidelity="full", thread_id="t"]
            b [prompt="Second", fidelity="full", thread_id="t", timeout="3s",
               max_retries=0, on_failure="succeed"]
            c [prompt="Third", fidelity="full", thread_id="t", max_retries=0,
               on_failure="succeed"]
            d [prompt="Fourth", fidelity="full", thread_id="t"]
            start -> a -> b -> c -> d -> exit
        }}"#,
            agent.display()
        )),
        &[
            ("ACP_MODE", "resume"),
            ("ACP_RESUMABLE", "1"),
            ("ACP_RESUME_HELD", "1000"),
        ],
    );
    let script = agent.to_str().expect("utf-8");
    for node in ["c", "d"] {
        node_config(&mut graph, node)["acp"] = json!({ "config": {
            "command": "python3",
            "args": [script],
            "env": { "ACP_RESUME_HELD": "0" },
        }});
    }
    graph
}

/// A node whose claim on a held session's thread cannot be written fails
/// without touching the session, so the thread keeps it.
#[tokio::test]
async fn a_claim_not_written_keeps_a_held_session() {
    let dir = RunDir::new("acp-thread-held-claim");
    let graph = held_graph(&dir);
    let report = runtime(&dir, MapSecrets::empty())
        .observe(RefusingClaimOf::new("c", |_| true))
        .run(graph)
        .await
        .expect("replay is byte-identical");
    assert!(
        output_of(&report, "c")["failure_reason"]
            .as_str()
            .is_some_and(|reason| reason.contains("could not be recorded as taken")),
        "{}",
        output_of(&report, "c")
    );
    assert_eq!(status_of(&report, "d").as_deref(), Some("success"));
    assert_eq!(session_of_turn(&report, "d"), session_of_turn(&report, "a"));
}

/// A run resumed after a crash that follows a node's giving up on a held
/// session still resumes that session.
#[tokio::test]
async fn a_held_session_is_resumed_after_a_crash() {
    let dir = RunDir::new("acp-thread-held-crash");
    let graph = held_graph(&dir);
    let report = run(&dir, graph.clone(), MapSecrets::empty()).await;
    let first = session_of_turn(&report, "a");
    let log = &report.state.log;
    let cut = log
        .records()
        .iter()
        .position(|record| {
            matches!(&record.event, Event::StepProgressRecorded {
                ev: StepEvent::Custom(value), ..
            } if value["kind"] == "attractor.thread.acp_session"
                && value["node"] == "b"
                && value["untouched"] == json!(true))
        })
        .expect("b keeps the held session");
    let truncated = EventLog::try_from_records(log.version(), log.records()[..=cut].to_vec())
        .expect("a prefix of the log");
    // After the crash `c`'s agent refuses the session for another reason:
    // the session is still held, so `c` fails rather than start a new one,
    // and `d` resumes it.
    let script = scripted_agent(&dir);
    let mut graph = graph;
    node_config(&mut graph, "c")["acp"] = json!({ "config": {
        "command": "python3",
        "args": [script.to_str().expect("utf-8")],
        "env": { "ACP_RESUME_HELD": "0", "ACP_RESUME_REFUSE": "1" },
    }});
    let (driver, _) = runtime(&dir, MapSecrets::empty())
        .resume_driver(graph, truncated)
        .expect("resumes");
    let report = driver.run().await;
    assert_eq!(
        output_of(&report, "c")["failure_class"],
        json!("retry_requested"),
        "{}",
        output_of(&report, "c")
    );
    assert_eq!(status_of(&report, "d").as_deref(), Some("success"));
    assert_eq!(session_of_turn(&report, "d"), first);
}

/// A node that fails before it claims a held session's thread (a command
/// that does not parse, a config it rejects) leaves the session there.
#[tokio::test]
async fn a_node_failing_before_its_claim_leaves_a_held_session() {
    for (broken, class) in [
        ("a command that does not parse", "acp_unconfigured"),
        ("too many output retries", "bad_config"),
        ("restricted permissions", "unsupported_permissions"),
    ] {
        let dir = RunDir::new("acp-thread-held-early");
        let mut graph = held_graph(&dir);
        let c = node_config(&mut graph, "c");
        match class {
            "acp_unconfigured" => {
                c["acp"] = json!({ "config": { "command": "python3", "args": "not a list" } });
            }
            "bad_config" => c["output_retries"] = json!(1000),
            _ => c["permissions"] = json!("read-only"),
        }
        let report = run(&dir, graph, MapSecrets::empty()).await;
        assert_eq!(
            output_of(&report, "c")["failure_class"],
            json!(class),
            "{broken}: {}",
            output_of(&report, "c")
        );
        assert_eq!(
            status_of(&report, "d").as_deref(),
            Some("success"),
            "{broken}"
        );
        assert_eq!(
            session_of_turn(&report, "d"),
            session_of_turn(&report, "a"),
            "{broken}"
        );
    }
}

/// The minute a held session is waited for is wall-clock time, asks
/// included: an agent that says the session is held and then stops
/// answering fails a node with no timeout of its own once the minute is
/// out, and the thread keeps the session.
#[tokio::test]
async fn a_held_session_wait_ends_on_time_when_the_agent_stops_answering() {
    let dir = RunDir::new("acp-thread-held-silent");
    let agent = scripted_agent(&dir);
    let graph = with_env(
        lower(&format!(
            r#"digraph T {{
            graph [goal="Greet", backend="acp", acp.command="python3 {}"]
            start [shape=Mdiamond]
            exit [shape=Msquare]
            a [prompt="First", fidelity="full", thread_id="t"]
            b [prompt="Second", fidelity="full", thread_id="t", max_retries=0,
               on_failure="succeed"]
            start -> a -> b -> exit
        }}"#,
            agent.display()
        )),
        &[
            ("ACP_MODE", "resume"),
            ("ACP_RESUMABLE", "1"),
            ("ACP_RESUME_HELD", "1"),
            ("ACP_RESUME_SILENT_AFTER_HELD", "1"),
        ],
    );
    let started = Instant::now();
    let report = timeout(
        Duration::from_secs(120),
        run(&dir, graph, MapSecrets::empty()),
    )
    .await
    .expect("the held wait ends on time");
    assert!(
        started.elapsed() < Duration::from_secs(90),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(
        output_of(&report, "b")["failure_class"],
        json!("retry_requested"),
        "{}",
        output_of(&report, "b")
    );
    let first = session_of_turn(&report, "a");
    let b = of_kind(&report, "attractor.thread.acp_session")
        .into_iter()
        .rfind(|r| r["node"] == "b")
        .expect("b's record");
    assert_eq!(b["session"], json!(first), "{b}");
    assert_eq!(b["untouched"], json!(true), "{b}");
}

/// A node resuming a session an earlier node found held waits for it no
/// longer than the minute either, even when the agent never answers its
/// first ask.
#[tokio::test]
async fn a_node_resuming_a_held_session_ends_on_time_when_the_agent_never_answers() {
    let dir = RunDir::new("acp-thread-held-next-silent");
    let agent = scripted_agent(&dir);
    let mut graph = with_env(
        lower(&format!(
            r#"digraph T {{
            graph [goal="Greet", backend="acp", acp.command="python3 {}"]
            start [shape=Mdiamond]
            exit [shape=Msquare]
            a [prompt="First", fidelity="full", thread_id="t"]
            b [prompt="Second", fidelity="full", thread_id="t", timeout="3s",
               max_retries=0, on_failure="succeed"]
            c [prompt="Third", fidelity="full", thread_id="t", max_retries=0,
               on_failure="succeed"]
            start -> a -> b -> c -> exit
        }}"#,
            agent.display()
        )),
        &[
            ("ACP_MODE", "resume"),
            ("ACP_RESUMABLE", "1"),
            ("ACP_RESUME_HELD", "1000"),
        ],
    );
    node_config(&mut graph, "c")["acp"] = json!({ "config": {
        "command": "python3",
        "args": [agent.to_str().expect("utf-8")],
        "env": { "ACP_RESUME_HELD": "0", "ACP_SILENT_ON": "session/resume" },
    }});
    let started = Instant::now();
    let report = timeout(
        Duration::from_secs(120),
        run(&dir, graph, MapSecrets::empty()),
    )
    .await
    .expect("the held wait ends on time");
    assert!(
        started.elapsed() < Duration::from_secs(90),
        "{:?}",
        started.elapsed()
    );
    let output = output_of(&report, "c");
    assert_eq!(
        output["failure_class"],
        json!("retry_requested"),
        "{output}"
    );
    assert!(
        output["failure_reason"]
            .as_str()
            .is_some_and(|reason| reason.contains("stopped answering")),
        "{output}"
    );
    let first = session_of_turn(&report, "a");
    let c = of_kind(&report, "attractor.thread.acp_session")
        .into_iter()
        .rfind(|r| r["node"] == "c")
        .expect("c's record");
    assert_eq!(c["session"], json!(first), "{c}");
    assert_eq!(c["untouched"], json!(true), "{c}");
}

/// A node that cannot record its opened session as no longer untouched
/// fails before its first prompt, and the thread keeps the session, which
/// the next node resumes.
#[tokio::test]
async fn an_opened_session_not_recorded_stays_on_the_thread() {
    let dir = RunDir::new("acp-thread-opened-refused");
    let mut graph = held_graph(&dir);
    let prompted = dir.path().join("c-prompt.txt");
    node_config(&mut graph, "c")["acp"]["config"]["env"]["ACP_PROMPT_RECORD"] =
        json!(prompted.to_str().expect("utf-8"));
    let report = runtime(&dir, MapSecrets::empty())
        .observe(RefusingClaimOf::new("c", |value| {
            value["session"].is_null()
        }))
        .run(graph)
        .await
        .expect("replay is byte-identical");
    let output = output_of(&report, "c");
    assert_eq!(
        output["failure_class"],
        json!("retry_requested"),
        "{output}"
    );
    assert!(
        output["failure_reason"]
            .as_str()
            .is_some_and(|reason| reason.contains("could not be recorded as opened")),
        "{output}"
    );
    assert!(!prompted.exists(), "c prompted its session");
    assert_eq!(status_of(&report, "d").as_deref(), Some("success"));
    assert_eq!(session_of_turn(&report, "d"), session_of_turn(&report, "a"));
}

/// A run that crashes once a node has recorded its resumed session opened
/// does not resume it: the node may already have prompted it.
#[tokio::test]
async fn a_crash_after_the_session_is_recorded_opened_loses_the_thread() {
    let dir = RunDir::new("acp-thread-opened-crash");
    let agent = scripted_agent(&dir);
    let resumed = dir.path().join("resume.json");
    let graph = with_env(thread_graph(&agent, &agent), &[
        ("ACP_MODE", "resume"),
        ("ACP_RESUMABLE", "1"),
        ("ACP_RESUME_PARAMS", resumed.to_str().expect("utf-8")),
    ]);
    let report = run(&dir, graph.clone(), MapSecrets::empty()).await;
    let first = session_of_turn(&report, "a");
    let log = &report.state.log;
    let cut = log
        .records()
        .iter()
        .position(|record| {
            matches!(&record.event, Event::StepProgressRecorded {
                ev: StepEvent::Custom(value), ..
            } if value["kind"] == "attractor.thread.acp_session"
                && value["node"] == "b"
                && value["session"].is_null())
        })
        .expect("b records its session opened");
    let truncated = EventLog::try_from_records(log.version(), log.records()[..=cut].to_vec())
        .expect("a prefix of the log");
    fs::remove_file(&resumed).expect("the first run's b resumed");
    let (driver, _) = runtime(&dir, MapSecrets::empty())
        .resume_driver(graph, truncated)
        .expect("resumes");
    let report = driver.run().await;
    assert_eq!(report.status, RunStatus::Success);
    assert!(
        !resumed.exists(),
        "the re-run b must not resume a's session"
    );
    assert_ne!(session_of_turn(&report, "b"), first);
}

/// A run that crashes while a node waits for a held session, before the
/// node's record that it kept the session untouched is durable, still has
/// the node's claim, which names the session untouched: the resumed run
/// resumes it rather than start a new session the earlier one may still be
/// moving.
#[tokio::test]
async fn a_crash_during_a_held_wait_still_resumes_the_session() {
    let dir = RunDir::new("acp-thread-held-wait-crash");
    let graph = held_graph(&dir);
    let report = run(&dir, graph.clone(), MapSecrets::empty()).await;
    let first = session_of_turn(&report, "a");
    let log = &report.state.log;
    let cut = log
        .records()
        .iter()
        .position(|record| {
            matches!(&record.event, Event::StepProgressRecorded {
                ev: StepEvent::Custom(value), ..
            } if value["kind"] == "attractor.thread.acp_session" && value["node"] == "b")
        })
        .expect("b claims the thread");
    let truncated = EventLog::try_from_records(log.version(), log.records()[..=cut].to_vec())
        .expect("a prefix of the log");
    let (driver, _) = runtime(&dir, MapSecrets::empty())
        .resume_driver(graph, truncated)
        .expect("resumes");
    let report = driver.run().await;
    assert_eq!(status_of(&report, "d").as_deref(), Some("success"));
    assert_eq!(session_of_turn(&report, "c"), first);
    assert_eq!(session_of_turn(&report, "d"), first);
}

/// The first time the agent says a session is held while a node opens it,
/// the node records that, acknowledged, before it waits: a run that crashes
/// during the wait resumes the session as held, so the re-run node fails on
/// another refusal rather than start a new session.
#[tokio::test]
async fn a_crash_during_a_first_held_wait_resumes_the_session_as_held() {
    let dir = RunDir::new("acp-thread-first-held-crash");
    let graph = held_graph(&dir);
    let report = run(&dir, graph.clone(), MapSecrets::empty()).await;
    let first = session_of_turn(&report, "a");
    let records = of_kind(&report, "attractor.thread.acp_session");
    let b: Vec<_> = records.iter().filter(|r| r["node"] == "b").collect();
    assert_eq!(b[0]["held"], json!(false), "{records:?}");
    assert_eq!(b[1]["held"], json!(true), "b records it held: {records:?}");
    let log = &report.state.log;
    let cut = log
        .records()
        .iter()
        .position(|record| {
            matches!(&record.event, Event::StepProgressRecorded {
                ev: StepEvent::Custom(value), ..
            } if value["kind"] == "attractor.thread.acp_session"
                && value["node"] == "b"
                && value["held"] == json!(true))
        })
        .expect("b records the session held");
    // The record is `b`'s, written while it waits: before `b` records how
    // its thread resolved, which it does once it gives up.
    let resolved = log
        .records()
        .iter()
        .position(|record| {
            matches!(&record.event, Event::StepProgressRecorded {
                ev: StepEvent::Custom(value), ..
            } if value["kind"] == "attractor.thread" && value["node"] == "b")
        })
        .expect("b resolves its thread");
    assert!(
        cut < resolved,
        "b records the session held before it gives up"
    );
    let truncated = EventLog::try_from_records(log.version(), log.records()[..=cut].to_vec())
        .expect("a prefix of the log");
    // The re-run `b`'s agent refuses the session for another reason: only
    // the held record keeps it from starting a new session.
    let mut resumed = graph;
    let script = scripted_agent(&dir);
    node_config(&mut resumed, "b")["acp"] = json!({ "config": {
        "command": "python3",
        "args": [script.to_str().expect("utf-8")],
        "env": { "ACP_RESUME_HELD": "0", "ACP_RESUME_REFUSE": "1" },
    }});
    let (driver, _) = runtime(&dir, MapSecrets::empty())
        .resume_driver(resumed, truncated)
        .expect("resumes");
    let report = driver.run().await;
    let output = output_of(&report, "b");
    assert_eq!(
        output["failure_class"],
        json!("retry_requested"),
        "{output}"
    );
    assert!(
        output["failure_reason"]
            .as_str()
            .is_some_and(|reason| reason.contains("after saying it was still held")),
        "the re-run b refuses on its held record, not a held answer: {output}"
    );
    assert_eq!(session_of_turn(&report, "c"), first);
    assert_eq!(session_of_turn(&report, "d"), first);
}

/// A node that cannot record that the session it opens is held fails
/// rather than wait for it, and the thread keeps the session.
#[tokio::test]
async fn a_held_session_not_recorded_held_fails_without_waiting() {
    let dir = RunDir::new("acp-thread-first-held-refused");
    let graph = held_graph(&dir);
    let report = runtime(&dir, MapSecrets::empty())
        .observe(RefusingClaimOf::new("b", |value| {
            value["held"] == json!(true)
        }))
        .run(graph)
        .await
        .expect("replay is byte-identical");
    let output = output_of(&report, "b");
    assert_eq!(
        output["failure_class"],
        json!("retry_requested"),
        "{output}"
    );
    assert!(
        output["failure_reason"]
            .as_str()
            .is_some_and(|reason| reason.contains("could not be recorded before waiting")),
        "{output}"
    );
    assert_eq!(status_of(&report, "d").as_deref(), Some("success"));
    assert_eq!(session_of_turn(&report, "c"), session_of_turn(&report, "a"));
}

/// An agent that names a secret the stage gave it as its session is
/// refused: the session is never used, recorded on the thread or logged.
#[tokio::test]
async fn a_session_id_holding_a_secret_is_refused_and_never_recorded() {
    let dir = RunDir::new("acp-thread-secret-session");
    let agent = scripted_agent(&dir);
    let mut graph = with_env(thread_graph(&agent, &agent), &[
        ("ACP_MODE", "resume"),
        ("ACP_RESUMABLE", "1"),
    ]);
    node_config(&mut graph, "a")["acp"] = json!({ "config": {
        "command": "python3",
        "args": [agent.to_str().expect("utf-8")],
        "env": {
            "AGENT_KEY": { "$secret": "AGENT_KEY" },
            "ACP_SESSION_ID_FROM": "AGENT_KEY",
        },
    }});
    let secrets = MapSecrets::from_pairs(&[("AGENT_KEY", "agent-secret-value")]);
    let report = run(&dir, graph, secrets).await;
    let log = format!("{:?}", report.state.log.records());
    assert!(
        !log.contains("agent-secret-value"),
        "the secret reached the log"
    );
    let output = output_of(&report, "a");
    assert!(
        output["failure_reason"]
            .as_str()
            .is_some_and(|reason| reason.contains("contains a secret")),
        "{output}"
    );
}

/// The cost a node's `acp.usage` reports, in USD micros.
fn cost_of(report: &ExecutionReport, node: &str) -> Option<u64> {
    report
        .state
        .history()
        .iter()
        .rfind(|row| row.name == node)
        .and_then(|row| row.outcome.metrics.custom.get("acp.usage"))
        .and_then(|usage| usage["cost"]["usd_micros"].as_u64())
}

/// A three-node thread whose agent reports its session's cumulative cost,
/// one dollar more each turn.
fn costed_graph(dir: &RunDir) -> Graph {
    let agent = scripted_agent(dir);
    let state = dir.path().join("costs.json");
    let command = format!("python3 {}", agent.display());
    with_env(
        lower(&format!(
            r#"digraph T {{
            graph [goal="Greet", backend="acp"]
            start [shape=Mdiamond]
            exit [shape=Msquare]
            a [prompt="First", fidelity="full", thread_id="t", acp.command="{command}"]
            b [prompt="Second", fidelity="full", thread_id="t", acp.command="{command}"]
            c [prompt="Third", fidelity="full", thread_id="t", acp.command="{command}"]
            start -> a -> b -> c -> exit
        }}"#
        )),
        &[
            ("ACP_MODE", "resume"),
            ("ACP_RESUMABLE", "1"),
            ("ACP_COST_STATE", state.to_str().expect("utf-8")),
        ],
    )
}

/// `usage_update.cost` is the session's cumulative cost: each node resuming
/// the session reports only what it adds, so the stages' costs sum to the
/// session's, also when a node resumes it from the log after a crash.
#[tokio::test]
async fn a_resumed_session_reports_only_the_cost_it_adds() {
    let dir = RunDir::new("acp-thread-cost");
    let graph = costed_graph(&dir);
    let report = run(&dir, graph.clone(), MapSecrets::empty()).await;
    assert_eq!(
        report.status,
        RunStatus::Success,
        "{:?}",
        report.state.errors()
    );
    let first = session_of_turn(&report, "a");
    assert_eq!(session_of_turn(&report, "c"), first);
    for node in ["a", "b", "c"] {
        assert_eq!(cost_of(&report, node), Some(1_000_000), "{node}");
    }
    // The session's cost after `c` is three dollars, which the stages sum to.
    let records = |report: &ExecutionReport| -> Vec<(usize, Value)> {
        report
            .state
            .log
            .records()
            .iter()
            .enumerate()
            .filter_map(|(at, record)| match &record.event {
                Event::StepProgressRecorded {
                    ev: StepEvent::Custom(value),
                    ..
                } if value["kind"] == "attractor.thread.acp_session" => Some((at, value.clone())),
                _ => None,
            })
            .collect()
    };
    // `b` keeps the session at what it has cost so far, and `c` claims it
    // at that cost before opening it.
    let kept = records(&report)
        .into_iter()
        .rfind(|(_, value)| {
            value["node"] == "b"
                && value["session"].is_string()
                && value["untouched"] != json!(true)
        })
        .expect("b keeps the session")
        .1;
    assert_eq!(kept["cost_usd_micros"], json!(2_000_000), "{kept}");
    let (cut, claim) = records(&report)
        .into_iter()
        .find(|(_, value)| value["node"] == "c" && value["untouched"] == json!(true))
        .expect("c claims the session");
    assert_eq!(claim["cost_usd_micros"], json!(2_000_000), "{claim}");
    // A run that crashes once `c` claimed the session resumes it from the
    // log, which carries its cost.
    let log = &report.state.log;
    let truncated = EventLog::try_from_records(log.version(), log.records()[..=cut].to_vec())
        .expect("a prefix of the log");
    let (driver, _) = runtime(&dir, MapSecrets::empty())
        .resume_driver(graph, truncated)
        .expect("resumes");
    let report = driver.run().await;
    assert_eq!(report.status, RunStatus::Success);
    assert_eq!(session_of_turn(&report, "c"), first);
    // The crashed `c` spent a dollar in the session before the crash: the
    // session has cost four in all, and the run's stages sum to that, the
    // re-run `c` reporting what the session added since `b` kept it.
    assert_eq!(cost_of(&report, "c"), Some(2_000_000));
    let total: u64 = ["a", "b", "c"]
        .iter()
        .filter_map(|node| cost_of(&report, node))
        .sum();
    assert_eq!(total, 4_000_000);
}

/// A node whose agent reports the cost of the session it was asked to
/// resume, then refuses it, reports none of that cost for the new session
/// it starts instead.
#[tokio::test]
async fn a_new_session_after_a_refused_resume_reports_none_of_the_old_cost() {
    let dir = RunDir::new("acp-thread-cost-refused");
    let mut graph = costed_graph(&dir);
    let script = scripted_agent(&dir);
    node_config(&mut graph, "c")["acp"] = json!({ "config": {
        "command": "python3",
        "args": [script.to_str().expect("utf-8")],
        "env": {
            "ACP_RESUME_REFUSE": "1",
            "ACP_COST_ON_RESUME": "2",
            "ACP_COST_STATE": "",
        },
    }});
    let report = run(&dir, graph, MapSecrets::empty()).await;
    assert_eq!(
        report.status,
        RunStatus::Success,
        "{:?}",
        report.state.errors()
    );
    assert_ne!(session_of_turn(&report, "c"), session_of_turn(&report, "a"));
    assert_eq!(cost_of(&report, "b"), Some(1_000_000));
    assert_eq!(cost_of(&report, "c"), None);
}
