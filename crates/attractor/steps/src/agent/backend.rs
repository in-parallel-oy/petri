//! The two agent transports share the step's output contract and repair loop.

use std::collections::BTreeMap;
use std::pin::pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use execution::hooks::{HookPoint, HookServiceHandle};
use frontend_attractor::kinds::RETRY_REQUESTED_CLASS;
use ir::{Control, Value};
use pebble_coding_agent::{CodingAgentExport, CodingInput, InputContent, ShutdownReason};
use serde::Deserialize;
use smol_str::SmolStr;
use steps::{SECRET_UNAVAILABLE_CLASS, StepCtx};
use tokio::sync::mpsc;
use tokio::time::{self, timeout_at};

use super::AgentConfig;
use crate::acp::{AcpError, AcpHooks, Client, Opened, Stage};
use crate::fallback::{ModelFailure, Plan};
use crate::hooks::{ToolHookBinding, step_view};
use crate::pebble::{NativeSession, Resume};
use crate::permissions;

/// How an agent node runs. The native API agent is the default, as Fabro's
/// `select_run_backend` picks `Api` for a node that names no backend; the
/// pinned bundles name none.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AgentBackend {
    Acp,
    #[default]
    Api,
}

/// The authored command is separate from workflow data. ACP still receives
/// their concatenation; only the native session expands skills.
pub(crate) enum Prompt {
    Authored {
        before: String,
        text:   String,
        after:  String,
    },
    Generated(String),
}

impl Prompt {
    fn assembled(self) -> String {
        match self {
            Self::Authored {
                mut before,
                text,
                after,
            } => {
                before.push_str(&text);
                before.push_str(&after);
                before
            }
            Self::Generated(text) => text,
        }
    }

    fn into_coding_input(self) -> CodingInput {
        match self {
            Self::Authored {
                before,
                text,
                after,
            } => CodingInput::from(prompt_content(text))
                .with_context(prompt_content(before), prompt_content(after)),
            Self::Generated(text) => CodingInput::text(text).without_skill_expansion(),
        }
    }
}

/// An absent prompt segment must not become an empty text block:
/// providers such as Anthropic reject those blocks, including on fallback.
fn prompt_content(text: String) -> InputContent {
    if text.is_empty() {
        InputContent::default()
    } else {
        InputContent::text(text)
    }
}

pub(crate) enum Session {
    Acp(Box<Client>),
    Pebble(Box<NativeSession>),
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum AgentError {
    #[error("agent cancelled")]
    Cancelled,
    #[error("{message}")]
    Failed { class: String, message: String },
    /// Opening failed once the agent said the session the node was to
    /// resume was still held, however it then failed (past the wait or the
    /// timeout, the agent exiting, another refusal). The node never touched
    /// the session, and something may still be moving it, so the thread
    /// keeps it; the node fails as `retry_requested`.
    #[error("{0}")]
    SessionHeld(String),
    /// A typed model error, kept whole so the stage reports its class and
    /// the prompt step's own plan can read it.
    #[error("{0}")]
    Model(ModelFailure),
}
impl AgentError {
    pub(crate) fn failed(class: impl Into<String>, message: impl Into<String>) -> Self {
        Self::Failed {
            class:   class.into(),
            message: message.into(),
        }
    }
}
/// Why an ACP node with restricted permissions fails.
pub(crate) const ACP_RESTRICTED_PERMISSIONS: &str =
    "backend=acp cannot enforce restricted agent permissions; use backend=api";

/// What an ACP node opens its session with.
pub(crate) struct AcpOpen<'a> {
    /// The session the node's thread holds for this agent, to resume.
    pub resume:      Option<&'a str>,
    /// Whether the agent last said that session was still held.
    pub held:        bool,
    /// Where the node's timeout ends, counted from before its thread's
    /// claim.
    pub deadline:    Option<Instant>,
    /// What the host delivered (steering, an interrupt) before the session
    /// opened, for its first turn.
    pub deferred:    Vec<Value>,
    /// The thread's record that `resume` is held, which the client writes,
    /// acknowledged, the first time the agent says so.
    pub held_record: Option<ir::StepEvent>,
    /// `resume`'s cumulative cost, in USD micros, as the agent last
    /// reported it: the node reports only what it adds.
    pub cost:        Option<u64>,
}

/// `future`, unless the node is cancelled first (`None`). A value the host
/// delivers meanwhile is kept in `deferred` for the session's first turn.
pub(crate) async fn unless_cancelled<T>(
    control: &mut mpsc::Receiver<Control>,
    deferred: &mut Vec<Value>,
    future: impl Future<Output = T>,
) -> Option<T> {
    let mut future = pin!(future);
    loop {
        tokio::select! {
            output = &mut future => return Some(output),
            control = control.recv() => match control {
                Some(Control::Deliver(value)) => deferred.push(value),
                _ => return None,
            },
        }
    }
}

/// `future` within `limit`, the deadline the node's timeout of so many
/// milliseconds sets: past it, the opening timed out.
async fn within<T>(
    limit: Option<(Instant, u64)>,
    future: impl Future<Output = Result<T, AcpError>>,
) -> Result<T, AcpError> {
    match limit {
        Some((deadline, ms)) => timeout_at(time::Instant::from_std(deadline), future)
            .await
            .unwrap_or(Err(AcpError::OpeningTimedOut(ms))),
        None => future.await,
    }
}

impl From<AcpError> for AgentError {
    /// A turn that fails after the agent started asks for a retry. Fabro's
    /// ACP backend turns every such failure (the process exits before the
    /// protocol completes, a protocol error, a rejected request, a stop
    /// reason other than `end_turn` or `refusal`) into a handler error
    /// (`handler/llm/acp.rs::acp_error_to_workflow`), and its engine retries
    /// a handler error while attempts remain (`handler/mod.rs::should_retry`
    /// is `is_retryable`, true for the handler stage). The same failures
    /// carry the `retry_requested` class here, so `max_retries` and
    /// `retry_policy` apply to them; the message keeps what went wrong.
    fn from(error: AcpError) -> Self {
        match error {
            AcpError::Cancelled => Self::Cancelled,
            AcpError::StopReason(reason) => Self::failed(
                RETRY_REQUESTED_CLASS,
                format!("the agent stopped with `{reason}`"),
            ),
            other => Self::failed(RETRY_REQUESTED_CLASS, other.to_string()),
        }
    }
}

impl Session {
    /// Open the node's session. `resume` says where a native conversation
    /// comes from (a plan's route, or a retained export with the plan it
    /// carries); an ACP node ignores it (ACP runs no fallback). `acp` names
    /// the ACP session a node continuing its thread resumes (the client
    /// starts a new one when the agent cannot, and [`Session::acp_session`]
    /// says which it got), the deadline the node's timeout set, and what
    /// the host delivered before the session opened.
    pub(crate) async fn open(
        config: &AgentConfig,
        ctx: &mut StepCtx,
        resume: Resume,
        acp: AcpOpen<'_>,
    ) -> Result<Self, AgentError> {
        match config.backend {
            AgentBackend::Api => NativeSession::open(config, ctx, resume)
                .await
                .map(|session| Self::Pebble(Box::new(session))),
            AgentBackend::Acp => {
                if permissions::effective(config.permissions, ctx) != crate::AgentPermissions::Full
                {
                    return Err(AgentError::failed(
                        "unsupported_permissions",
                        ACP_RESTRICTED_PERMISSIONS,
                    ));
                }
                let command = config
                    .command()
                    .map_err(|e| AgentError::failed("acp_unconfigured", e))?;
                if config.model.is_some()
                    || config.provider.is_some()
                    || config.reasoning_effort.is_some()
                {
                    tracing::warn!(node = %config.node, "the ACP command owns model selection; model, provider and reasoning_effort are observer metadata");
                }
                // The agent's environment: the workflow's secrets and the
                // command's own `env`, references resolved. Nothing else of
                // the run's secrets, not even a product's API key.
                let spec = command
                    .spec(ctx.secrets.as_ref())
                    .map_err(|e| AgentError::failed(SECRET_UNAVAILABLE_CLASS.as_str(), e))?;
                let stage = Stage {
                    node:    ctx.node.clone(),
                    firing:  ctx.firing,
                    attempt: ctx.attempt,
                    scope:   ctx.scope,
                    masker:  ctx.secrets.masker(),
                };
                // The deadline counts from before the thread's claim:
                // starting the agent (a spawn layer resolving its
                // credentials, say), readying its hooks and opening its
                // session (a held session waited for, above all) all count
                // against it. A cancel stops any of them.
                let AcpOpen {
                    resume: acp_resume,
                    held: acp_held,
                    deadline,
                    mut deferred,
                    held_record,
                    cost,
                } = acp;
                let limit = deadline.zip(config.timeout_ms);
                // A spawn cut off has no process to stop yet, or one the
                // executor's scope release fences.
                let spawn = within(
                    limit,
                    Client::spawn(ctx.env.as_ref(), spec, ctx.logs.clone(), stage),
                );
                let spawned = unless_cancelled(&mut ctx.control, &mut deferred, spawn).await;
                let mut client = match spawned.unwrap_or(Err(AcpError::Cancelled)) {
                    Ok(client) => client,
                    Err(error @ (AcpError::OpeningTimedOut(_) | AcpError::Cancelled)) => {
                        return Err(error.into());
                    }
                    Err(error) => {
                        return Err(AgentError::failed("spawn_failed", error.to_string()));
                    }
                };
                // The hook service is asked at the two boundaries ACP has (a
                // permission request, a reported tool call finishing),
                // whoever serves it. The service also says which tool hooks
                // are configured, so the node can say what each one sees.
                let hooks = ctx.capability::<HookServiceHandle>().map(|handle| {
                    let service = &handle.0;
                    let mut post = service.configured_hooks(HookPoint::AfterToolUse);
                    post.extend(service.configured_hooks(HookPoint::AfterToolFailure));
                    let binding = ToolHookBinding::new(
                        service.clone(),
                        step_view(
                            ctx,
                            "agent",
                            &config.label,
                            &config.kv,
                            permissions::effective(config.permissions, ctx),
                        ),
                        ctx.node.clone(),
                        ctx.firing,
                        ctx.attempt,
                    );
                    Arc::new(AcpHooks::new(
                        binding,
                        service.configured_hooks(HookPoint::BeforeToolUse),
                        post,
                    ))
                });
                let subagents = command.is_codex_acp();
                // Every opening request (`initialize`, `session/resume`,
                // `session/new`, an authentication) waits within the
                // timeout: an agent that never answers one is terminated.
                let workspace = ctx.env.workspace_path();
                let open = within(limit, async {
                    if let Some(hooks) = hooks {
                        client.with_hooks(hooks).await;
                    }
                    client.resuming_cost(cost);
                    if acp_held {
                        client.resuming_held();
                    } else if let Some(record) = held_record {
                        client.recording_held(record);
                    }
                    client
                        .open_session(workspace, subagents, acp_resume, deadline)
                        .await
                });
                let opened = unless_cancelled(&mut ctx.control, &mut deferred, open)
                    .await
                    .unwrap_or(Err(AcpError::Cancelled));
                if let Err(error) = opened {
                    let held = client.was_held() && error != AcpError::Cancelled;
                    client.terminate(ctx.env.grace()).await;
                    return Err(if held {
                        AgentError::SessionHeld(error.to_string())
                    } else {
                        error.into()
                    });
                }
                client.first_turn_by(deadline);
                client.defer(deferred);
                Ok(Self::Acp(Box::new(client)))
            }
        }
    }
    /// Values the host delivered after the session opened and before its
    /// first turn, for that turn. A native session takes them as it runs.
    pub(crate) fn defer(&mut self, values: Vec<Value>) {
        if let Self::Acp(client) = self {
            client.defer(values);
        }
    }

    /// The ACP agent's root session and how it was opened. A native session
    /// has none.
    pub(crate) fn acp_session(&self) -> Option<(&str, Opened)> {
        match self {
            Self::Acp(client) => client.session_id().zip(client.opened()),
            Self::Pebble(_) => None,
        }
    }

    /// The ACP session's cumulative cost, in USD micros: what the agent last
    /// reported, else what a resumed session had cost before this node.
    pub(crate) fn acp_cost(&self) -> Option<u64> {
        match self {
            Self::Acp(client) => client.cumulative_cost(),
            Self::Pebble(_) => None,
        }
    }

    /// One prompt turn. `deadline` is the node's `timeout`, which an ACP
    /// agent consumes itself (`TimeoutPolicy::HandlerManaged`, as Fabro hands
    /// its `timeout_ms` to the ACP turn): a turn that outlives it is
    /// terminated and asks for a retry (class `retry_requested`), as Fabro's
    /// timed-out turn is a retryable handler error. A native Pebble session
    /// ignores it; the driver's interview-aware timer owns that deadline.
    pub(crate) async fn prompt(
        &mut self,
        prompt: Prompt,
        control: &mut mpsc::Receiver<Control>,
        grace: Duration,
        deadline: Option<Duration>,
    ) -> Result<String, AgentError> {
        match self {
            Self::Acp(client) => {
                let text = prompt.assembled();
                // The first turn ends where the node's deadline does, which
                // opening the session counted against; a later one has the
                // whole timeout. A turn with no time left is not sent.
                let ends = client
                    .take_first_turn_deadline()
                    .or_else(|| deadline.map(|d| Instant::now() + d));
                let result = match ends {
                    Some(ends) if ends <= Instant::now() => None,
                    Some(ends) => {
                        let turn = client.prompt(&text, control, grace);
                        timeout_at(time::Instant::from_std(ends), turn).await.ok()
                    }
                    None => Some(client.prompt(&text, control, grace).await),
                };
                let Some(result) = result else {
                    client.terminate(grace).await;
                    return Err(AgentError::failed(
                        RETRY_REQUESTED_CLASS,
                        format!(
                            "the agent turn timed out after {}ms",
                            deadline
                                .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
                        ),
                    ));
                };
                result.map(|turn| turn.text).map_err(Into::into)
            }
            Self::Pebble(session) => session.prompt(prompt.into_coding_input(), control).await,
        }
    }
    /// The native session's fallback plan at the route it reached, after
    /// any failover Pebble ran. An ACP session has no plan.
    pub(crate) fn plan(&self) -> Option<Plan> {
        match self {
            Self::Acp(_) => None,
            Self::Pebble(session) => Some(session.plan()),
        }
    }
    pub(crate) async fn shutdown(
        &mut self,
        reason: ShutdownReason,
        grace: Duration,
    ) -> Result<(), AgentError> {
        match self {
            Self::Acp(client) => {
                client.terminate(grace).await;
                Ok(())
            }
            Self::Pebble(session) => session.shutdown(reason).await,
        }
    }
    /// The native conversation, warm, for the next node on its thread. An
    /// ACP session has none.
    pub(crate) fn export(&self) -> Option<CodingAgentExport> {
        match self {
            Self::Acp(_) => None,
            Self::Pebble(session) => Some(session.export()),
        }
    }
    /// ACP does not report tracked native writes. An empty list is absence,
    /// not a claim that a stage made no filesystem changes.
    pub(crate) fn take_files_touched(&mut self) -> Vec<String> {
        match self {
            Self::Acp(_) => Vec::new(),
            Self::Pebble(session) => session.take_files_touched(),
        }
    }

    pub(crate) fn metrics(&self, turns: u64) -> BTreeMap<SmolStr, Value> {
        match self {
            Self::Acp(client) => client.metrics(turns),
            Self::Pebble(session) => session.metrics(),
        }
    }
}
