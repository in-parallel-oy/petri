//! `attractor/agent`: ACP or native Pebble, with shared prompt assembly,
//! output validation, repair turns, and routing.
//!
//! The prompt is Fabro's: the fidelity preamble for the mode the incoming
//! edge, the node and the graph resolve to ([`crate::fidelity`]), the node's
//! prompt, and the output contract. A native node at `full` fidelity with a
//! resolved thread continues the thread's retained conversation
//! ([`crate::sessions`]); every other node starts fresh. A native session
//! reads the project documents Fabro's profile selects ([`crate::memory`])
//! and runs its tools through the hook middleware ([`crate::hooks::tools`]).
//! An ACP agent gets the same prompt; its tool hooks are best effort. An ACP
//! node at `full` fidelity with a resolved thread resumes the agent session
//! the thread keeps, when the same agent runs it and can resume it
//! ([`crate::sessions`]).
//!
//! A native node runs on a fallback plan ([`crate::fallback`]): the route
//! its model and provider resolve to, then the targets `[run.model.fallbacks]`
//! configures for that model. The plan is the one admission froze on the
//! node's config when the runtime had a catalog ([`crate::admission`]),
//! else the node builds it. Pebble runs the plan's remaining routes: a
//! provider-local model error moves the conversation to the next route, and
//! the session mirrors each move as Petri's events; a retained thread
//! carries its plan, at the route reached, to the next node.

pub(crate) mod backend;
use std::collections::BTreeMap;
use std::env;
use std::time::{Duration, Instant};

pub use backend::AgentBackend;
use backend::{AcpOpen, AgentError, Prompt, Session, unless_cancelled};
use execution::ExecutionIdentity;
use execution::controls::LiveTurns;
use frontend_attractor::Policy;
use frontend_attractor::kinds::{
    AGENT_KIND, MAX_OUTPUT_RETRIES, RETRY_REQUESTED_CLASS, StageOutcome,
};
use frontend_attractor::mcps::McpServer;
use frontend_attractor::subagents::SubagentConfig;
use ir::{Attempt, FiringId, LogStream, Metrics, Outcome, Status, StepKindId, Value};
use pebble_coding_agent::ShutdownReason;
use serde::Deserialize;
use serde_json::json;
use smol_str::SmolStr;
use steps::{ProgressError, ProgressSender, Step, StepCtx};
use tokio::time::{self, timeout_at};

use crate::acp::{AgentCommand, EnvValue, Opened};
use crate::blobs::{self, OutputStore};
use crate::contract::{Contract, Parsed, repair_message, validate};
use crate::fallback::{self, FrozenPlan, Plan, Route, StageRequest};
use crate::fidelity::{
    self, Fidelity, Incoming, Preamble, Resolved, Source, StageInfo, ThreadConfig,
};
use crate::outcome::{ExplicitRoutes, Stage};
use crate::pebble::{PebbleClient, Resume};
use crate::sessions::{self, AcpLookup, AcpThread, Retained, SessionService};
use crate::stage::{self, RunInfo};
use crate::{compaction, permissions};

pub const KIND: StepKindId = AGENT_KIND;

/// The environment variable naming the ACP command for nodes that set none.
pub const DEFAULT_COMMAND_ENV: &str = "PETRI_ACP_COMMAND";

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentConfig {
    /// Tool permissions for this stage, capped by the embedding host.
    #[serde(default)]
    pub permissions:          crate::AgentPermissions,
    #[serde(default)]
    pub backend:              AgentBackend,
    pub label:                String,
    pub node:                 String,
    #[serde(default)]
    pub kind:                 Option<String>,
    #[serde(default)]
    pub goal:                 String,
    #[serde(default)]
    pub prompt:               String,
    #[serde(default)]
    pub model:                Option<String>,
    #[serde(default)]
    pub provider:             Option<String>,
    #[serde(default)]
    pub reasoning_effort:     Option<String>,
    #[serde(default)]
    pub fidelity:             Option<String>,
    #[serde(default)]
    pub default_fidelity:     Option<String>,
    #[serde(default)]
    pub thread_id:            Option<String>,
    #[serde(default)]
    pub default_thread:       Option<String>,
    #[serde(default)]
    pub classes:              Vec<String>,
    /// The token that fired the node: the incoming edge's `from`,
    /// `fidelity` and `thread_id`.
    #[serde(default)]
    pub incoming:             Value,
    /// The node is a parallel branch's first node: threads are inert and
    /// `full` degrades.
    #[serde(default)]
    pub branch:               bool,
    /// Read project documents. Agent nodes always do; the flag is a prompt
    /// node's.
    #[serde(default = "default_true")]
    pub project_memory:       bool,
    #[serde(default)]
    pub speed:                Option<String>,
    #[serde(default)]
    pub max_tokens:           Option<i64>,
    /// `[run.model.fallbacks]` as lowered: the chains keyed by the requested
    /// model, references as written. Absent once admission resolved them.
    #[serde(default)]
    pub fallbacks:            BTreeMap<String, Vec<String>>,
    /// The plan admission froze for this node (`crate::admission`): the
    /// concrete routes and the notices. Absent when the graph was admitted
    /// without a catalog; the node then builds its own.
    #[serde(default)]
    pub plan:                 Option<FrozenPlan>,
    /// Context compaction, Fabro's values unless the frontend says otherwise
    /// (`crate::compaction`).
    #[serde(default)]
    pub compaction:           compaction::CompactionSettings,
    /// The workflow's own skill directories (`[run.agent] skills`), searched
    /// after Fabro's conventional ones.
    #[serde(default)]
    pub skill_dirs:           Vec<String>,
    /// The sub-agent tools a native session advertises and the bound on its
    /// agent tree; the lowering writes the reference defaults.
    #[serde(default)]
    pub subagents:            SubagentConfig,
    /// Every stage of the workflow, for the preamble.
    #[serde(default)]
    pub stages:               Value,
    #[serde(default)]
    pub output_schema:        Option<Value>,
    #[serde(default = "default_output_retries")]
    pub output_retries:       u64,
    #[serde(default)]
    pub acp:                  Option<Value>,
    /// The workflow environment's secret references, resolved when the agent
    /// starts, for the ACP agent and a native session's tool shells.
    #[serde(default)]
    pub env:                  BTreeMap<String, EnvValue>,
    /// The run's `[run.agent.mcps]` servers a native session connects to.
    #[serde(default)]
    pub mcps:                 Vec<McpServer>,
    #[serde(default)]
    pub on_failure:           Option<Policy>,
    #[serde(default)]
    pub on_retries_exhausted: Option<Policy>,
    /// The node's explicit routes, for failure promotion.
    #[serde(default, rename = "routes")]
    pub explicit_routes:      Option<ExplicitRoutes>,
    #[serde(default)]
    pub timeout_ms:           Option<u64>,
    #[serde(default)]
    pub kv:                   Value,
    /// A `for_each` branch's item, rendered as fenced untrusted data by the
    /// branch step. Appended after the prompt, as Fabro appends it.
    #[serde(default)]
    pub item_data:            Option<String>,
    /// The context key whose value is the node's message (`prompt_source`):
    /// a conversation the node continues gets that text alone, a new one
    /// gets it after the prompt. Absent unless the node names a key.
    #[serde(default)]
    pub prompt_source:        Option<String>,
    #[serde(default)]
    pub nodes:                Value,
}

fn default_output_retries() -> u64 {
    2
}

fn default_true() -> bool {
    true
}

/// The `kind` of the `StepEvent::Custom` payload an agent node emits when
/// its fidelity and thread resolve: `{ kind, node, firing, attempt, fidelity,
/// fidelity_source, thread, thread_source, reused, backend }`.
pub const THREAD_EVENT: &str = "attractor.thread";

/// The `kind` of the `StepEvent::Custom` payload an ACP node on a `full`
/// thread emits when it ends: `{ kind, node, firing, attempt, thread, agent,
/// session }`, the agent's root session the thread keeps, or `null` when the
/// node failed and the thread lost its conversation. A restarted run resumes
/// the thread's conversation from the last one (`crate::sessions`).
pub const ACP_SESSION_EVENT: &str = "attractor.thread.acp_session";

/// The field of an [`ACP_SESSION_EVENT`] that keeps a session holding the
/// session's cumulative cost, in USD micros, as the agent last reported it,
/// so a node resuming it, in this run or a restarted one, reports only the
/// cost it adds.
pub const ACP_SESSION_COST: &str = "cost_usd_micros";

/// The `kind` of the `StepEvent::Custom` payload an agent node emits when a
/// host's interrupt stopped its current model turn, on either backend:
/// `{ kind, node, firing, attempt, backend, session }`. The session stays
/// open and the node continues with its next input. On the native backend
/// Pebble's own `RoundInterrupted` precedes it in the backend envelope.
pub const INTERRUPTED_EVENT: &str = "attractor.turn.interrupted";

pub struct AgentStep;

impl AgentConfig {
    fn command(&self) -> Result<AgentCommand, String> {
        self.command_or(env::var(DEFAULT_COMMAND_ENV).ok().as_deref())
    }

    /// The node's agent, else `default` (the `PETRI_ACP_COMMAND` line), with
    /// the workflow's secrets beneath its own env whichever names it.
    fn command_or(&self, default: Option<&str>) -> Result<AgentCommand, String> {
        Ok(self.named_command(default)?.with_workflow_env(&self.env))
    }

    fn named_command(&self, default: Option<&str>) -> Result<AgentCommand, String> {
        if let Some(acp) = &self.acp {
            if let Some(line) = acp.get("command").and_then(Value::as_str) {
                return AgentCommand::from_command_line(line);
            }
            if let Some(config) = acp.get("config") {
                return AgentCommand::from_config(config);
            }
        }
        match default {
            Some(line) if !line.trim().is_empty() => AgentCommand::from_command_line(line),
            _ => Err(format!(
                "node `{}` names no ACP agent: set `acp.command` or `acp.config` on the node or \
                 the graph, or {DEFAULT_COMMAND_ENV} in the environment",
                self.node
            )),
        }
    }

    fn contract(&self) -> Result<Contract, String> {
        Contract::from_config(self.output_schema.as_ref())
    }

    /// Fabro's resolution of this node's fidelity and thread. `degrade` is
    /// the resume fallback: the thread's conversation is gone.
    pub fn resolve(&self, degrade: bool) -> Resolved {
        let config = ThreadConfig {
            fidelity:         self.fidelity.clone(),
            default_fidelity: self.default_fidelity.clone(),
            thread_id:        self.thread_id.clone(),
            default_thread:   self.default_thread.clone(),
            classes:          self.classes.clone(),
        };
        fidelity::resolve(
            &config,
            &Incoming::from_value(&self.incoming),
            self.branch,
            degrade,
        )
    }

    /// The text `prompt_source` names in the run context: a string as it is,
    /// anything else as JSON, a value the context stores by reference read
    /// back whole. `None` when the node names no key, or the key holds
    /// nothing yet (no value, or blank text).
    async fn message(&self, store: Option<&OutputStore>) -> Option<String> {
        let mut value = self.kv.get(self.prompt_source.as_deref()?)?.clone();
        if let Some(store) = store {
            value = blobs::hydrate(value, store.0.as_ref()).await;
        }
        let text = match value {
            Value::Null => return None,
            Value::String(text) => text,
            other => other.to_string(),
        };
        (!text.trim().is_empty()).then_some(text)
    }

    /// The prompt as the agent receives it: the preamble for `fidelity`,
    /// the node's prompt, the contract. The node's prompt stays separate so
    /// only it is open to skill expansion.
    ///
    /// `message` is the `prompt_source` text. It follows the prompt, or, in a
    /// conversation the node `continued`, which already holds its
    /// instructions, is the whole message. It is run data, so no skill in it
    /// is expanded.
    fn session_prompt(
        &self,
        fidelity: Fidelity,
        run_id: &str,
        contract: &Contract,
        message: Option<String>,
        continued: bool,
    ) -> Prompt {
        if continued && let Some(mut message) = message {
            message.push_str(&contract.prompt_suffix());
            return Prompt::Generated(message);
        }
        let stages: Vec<StageInfo> = fidelity::stages(&self.stages);
        let preamble = Preamble {
            goal: &self.goal,
            run_id,
            stages: &stages,
            nodes: &self.nodes,
            kv: &self.kv,
        };
        let before = preamble.prefix(fidelity);
        let mut after = String::new();
        if let Some(item) = self.item_data.as_deref().filter(|item| !item.is_empty()) {
            // A `for_each` branch's item follows the prompt, as Fabro renders
            // the target for one item.
            after.push_str("\n\n");
            after.push_str(item);
        }
        if let Some(message) = message {
            after.push_str("\n\n");
            after.push_str(&message);
        }
        after.push_str(&contract.prompt_suffix());
        Prompt::Authored {
            before,
            text: self.prompt.clone(),
            after,
        }
    }

    /// The `provider/model` selector a native session runs on.
    pub fn selector(&self) -> Option<String> {
        let model = self.model.as_deref().filter(|s| !s.trim().is_empty())?;
        Some(self.provider.as_ref().map_or_else(
            || model.to_owned(),
            |provider| {
                if model.starts_with(&format!("{provider}/")) {
                    model.to_owned()
                } else {
                    format!("{provider}/{model}")
                }
            },
        ))
    }
}

#[async_trait::async_trait]
impl Step for AgentStep {
    const NAME: &'static str = "attractor/agent";
    type Config = AgentConfig;

    async fn run(&self, config: AgentConfig, mut ctx: StepCtx) -> Outcome {
        // An ACP node on a `full` thread leaves the thread either the
        // session it ran in or nothing: however the node ends without
        // keeping one (a bad config, a command that does not parse, a
        // session that never opens, a failed or cancelled turn), the thread
        // is lost, except a session its agent said it still held, which a
        // node that did not cancel never touched.
        let acp_thread = (config.backend == AgentBackend::Acp)
            .then(|| config.resolve(false))
            .filter(|resolved| resolved.fidelity == Fidelity::Full)
            .and_then(|resolved| resolved.thread);
        let agent = config.command().ok().map(|command| command.identity());
        let node = config.node.clone();
        let mut recorded = false;
        let mut took = None;
        let outcome = self.stage(config, &mut ctx, &mut recorded, &mut took).await;
        if let Some(thread) = acp_thread
            && !recorded
        {
            let sessions = ctx.capability::<SessionService>();
            // A node that failed before it took the thread (a bad config, a
            // command that does not parse) never touched a session the
            // agent said it still held: the thread keeps it, unless the node
            // runs another agent, whose node loses the thread as it would at
            // its take. A cancel then still loses it. Once the node took the
            // thread, a held session the thread holds is one another node
            // kept since, which this node never saw: the thread keeps it.
            // Whether to lose the thread is read and acted on in one step,
            // so a session another node keeps meanwhile is not lost on a
            // stale reading.
            let cancelled = matches!(outcome.status, Status::Cancelled);
            let spare = |found: &AcpLookup| match took {
                None if cancelled => false,
                None => sessions::held_for(found, agent.as_deref()),
                // Without the run's sessions the take marked nothing, and the
                // log still shows the session this node took.
                Some(_) => sessions.is_some() && sessions::held_for(found, None),
            };
            // The loss is recorded when the node took the thread's session
            // (its take recorded nothing), or the thread held one until now;
            // a thread already lost was recorded so by whoever lost it, and
            // may be another node's, taken and claimed in the log since.
            match sessions::lose_acp_thread(&ctx, sessions.as_deref(), &thread, spare) {
                Some(held_one) if held_one || took == Some(Took::Session) => {
                    let event =
                        acp_session_event(ctx.firing, ctx.attempt, &node, &thread, None, None);
                    let _ = ctx.logs.send(event).await;
                }
                _ => {}
            }
        }
        outcome
    }
}

impl AgentStep {
    /// The stage itself. `recorded` is set once an ACP node on a `full`
    /// thread has recorded what it leaves the thread: the loss it records
    /// before touching the session, then the session it keeps, or a held
    /// session it kept untouched.
    async fn stage(
        &self,
        mut config: AgentConfig,
        ctx: &mut StepCtx,
        recorded: &mut bool,
        took: &mut Option<Took>,
    ) -> Outcome {
        let store = ctx.capability::<OutputStore>();
        if let Some(store) = &store {
            blobs::restore_fabro_view(&mut config.kv, &mut config.nodes, store.0.as_ref()).await;
        }
        let message = config.message(store.as_deref()).await;
        let on_failure = config.on_failure;
        let on_retries_exhausted = config.on_retries_exhausted;
        let final_attempt = ctx.is_final_attempt();
        let routes = config.explicit_routes.clone();
        let kv = config.kv.clone();
        let fail = |reason: String, class: &str| {
            Stage::failed(reason, class, on_failure)
                .with_routing(routes.clone(), kv.clone())
                .with_retries(on_retries_exhausted, final_attempt)
                .into_outcome(&config.node)
        };
        if config.output_retries > MAX_OUTPUT_RETRIES {
            return fail(
                format!(
                    "`output_retries={}` exceeds the hard maximum of {MAX_OUTPUT_RETRIES}",
                    config.output_retries
                ),
                "bad_config",
            );
        }
        let contract = match config.contract() {
            Ok(contract) => contract,
            Err(message) => return fail(message, "bad_config"),
        };
        let started = Instant::now();
        stage::record(ctx);
        let run_id = ctx
            .capability::<RunInfo>()
            .map(|run| run.run_id.clone())
            .unwrap_or_default();
        // A retained thread is reused only by a native node at effective
        // `full` fidelity; a retained conversation the run lost (a resume, a
        // failed predecessor) degrades the node to `summary:high`, as Fabro
        // documents.
        let sessions = ctx.capability::<SessionService>();
        let mut resolved = config.resolve(false);
        // A summary rebuild still belongs to a full-fidelity thread. Keep
        // its successful export so only the first node needs the fallback.
        let retain_thread = resolved.fidelity == Fidelity::Full;
        let mut retained: Option<Retained> = None;
        // How many nodes had used the retained thread, taken with it.
        let mut thread_uses = 0;
        // A native node's fallback plan: its route, then the configured
        // chain for that model. An ACP node has no plan (the command owns
        // its model).
        let mut planned: Option<FrozenPlan> = None;
        if config.backend == AgentBackend::Api {
            let Some(client) = ctx.capability::<PebbleClient>() else {
                return fail(
                    "Native Pebble requires a PebbleClient capability".into(),
                    "pebble_unconfigured",
                );
            };
            // A provider with no model (`--provider` alone, or a bare
            // `default_provider`) runs the provider's default model.
            if let Err(message) = fallback::fill_provider_default(
                &client.0,
                &mut config.model,
                config.provider.as_deref(),
            ) {
                return fail(
                    format!("agent node `{}`: {message}", config.node),
                    "bad_config",
                );
            }
            let request = StageRequest::for_agent(&config);
            planned = match fallback::plan_for_stage(ctx, &client.0, &request).await {
                Ok(planned) => Some(planned),
                Err(AgentError::Cancelled) => return Outcome::cancelled(),
                Err(AgentError::Failed { class, message }) => return fail(message, &class),
                Err(AgentError::SessionHeld(message)) => {
                    return fail(message, RETRY_REQUESTED_CLASS);
                }
                Err(AgentError::Model(failure)) => {
                    return fail(failure.to_string(), &failure.class());
                }
            };
        }
        let requested_selector = planned
            .as_ref()
            .map(|p| p.original.selector())
            .unwrap_or_default();
        if config.backend == AgentBackend::Api
            && resolved.fidelity == Fidelity::Full
            && let Some(thread) = resolved.thread.clone()
        {
            retained = sessions.as_ref().and_then(|s| s.take(&thread));
            thread_uses = retained.as_ref().map_or(0, |kept| kept.uses);
            match &retained {
                Some(kept) if requested_selector != kept.selector => {
                    ctx.log(
                        LogStream::Stderr,
                        format!(
                            "thread `{thread}` was retained on `{}`; this node runs \
                             `{requested_selector}`, so it starts a fresh conversation",
                            kept.selector,
                        ),
                    )
                    .await;
                    retained = None;
                }
                None if sessions.as_ref().is_some_and(|s| s.lost(&thread))
                    || sessions::lost_on_resume(ctx, &thread) =>
                {
                    resolved = config.resolve(true);
                }
                _ => {}
            }
        }
        // An ACP node at effective `full` fidelity resumes the thread's
        // conversation when the same agent holds it; the agent keeps the
        // conversation in the scope. Another agent starts fresh, and a lost
        // conversation degrades the node as on the native backend.
        // A node the ACP backend cannot run (restricted permissions, a
        // command that does not parse) fails before it claims the thread, so
        // it touches nothing: a session the agent said it still held stays
        // on the thread.
        if config.backend == AgentBackend::Acp {
            if permissions::effective(config.permissions, ctx) != crate::AgentPermissions::Full {
                return fail(
                    backend::ACP_RESTRICTED_PERMISSIONS.to_owned(),
                    "unsupported_permissions",
                );
            }
            if let Err(error) = config.command() {
                return fail(error, "acp_unconfigured");
            }
        }
        let acp_agent = (config.backend == AgentBackend::Acp)
            .then(|| config.command().ok().map(|command| command.identity()))
            .flatten();
        let mut acp_resume: Option<String> = None;
        // The agent last said the session was still held, and no node has
        // touched it since.
        let mut acp_held = false;
        // The resumed session's cumulative cost, which the node does not
        // report as its own.
        let mut acp_cost: Option<u64> = None;
        if let Some(agent) = &acp_agent
            && resolved.fidelity == Fidelity::Full
            && let Some(thread) = resolved.thread.clone()
        {
            // Taken, not only read: a node on the thread in a parallel
            // branch then finds it lost rather than resume the same session.
            let taken = sessions::take_acp_thread(ctx, sessions.as_deref(), &thread);
            *took = Some(if taken == AcpLookup::Lost {
                Took::Lost
            } else {
                Took::Session
            });
            match taken {
                AcpLookup::Kept(kept) if &kept.agent == agent => {
                    acp_cost = kept.cost;
                    acp_resume = Some(kept.session);
                }
                AcpLookup::Held(kept) if &kept.agent == agent => {
                    acp_held = true;
                    acp_cost = kept.cost;
                    acp_resume = Some(kept.session);
                }
                // Another agent's conversation is lost to this one: the new
                // session starts from the preamble, as after any loss.
                AcpLookup::Kept(kept) | AcpLookup::Held(kept) => {
                    ctx.log(
                        LogStream::Stderr,
                        format!(
                            "thread `{thread}` was kept by `{}`; this node runs `{agent}`, so it \
                             starts a new session",
                            kept.agent,
                        ),
                    )
                    .await;
                    resolved = config.resolve(true);
                }
                AcpLookup::Lost => resolved = config.resolve(true),
                AcpLookup::Unused => {}
            }
        }
        // The native node's thread is settled; an ACP node's is once its
        // session is open.
        if config.backend == AgentBackend::Api {
            record_thread(ctx, &config, &resolved, retained.is_some()).await;
        }
        // Whether the node's session continues an earlier node's
        // conversation; an ACP node's is known once its session is open.
        let mut continued = retained.is_some();
        // A retained thread continues on its own plan, at the route it
        // reached; a fresh session starts this node's plan at its original.
        // Pebble runs the routes after the one reached; the session's plan
        // is read back once the node's turns are done.
        let (plan, resume) = match (retained, planned) {
            (Some(kept), _) => {
                let plan = kept.plan.clone();
                (kept.plan, Resume::Export {
                    export: Box::new(kept.export),
                    plan,
                })
            }
            (None, Some(frozen)) => {
                let plan = frozen.plan();
                fallback::Stage::of(ctx).plan(&plan, &frozen.notices).await;
                (plan.clone(), Resume::Fresh(plan))
            }
            (None, None) => {
                let plan = Plan::single(Route {
                    provider:         "acp".into(),
                    model:            config.model.clone().unwrap_or_default(),
                    reasoning_effort: None,
                    speed:            None,
                });
                (plan.clone(), Resume::Fresh(plan))
            }
        };
        // The node's timeout starts here for an ACP node: claiming its
        // thread, starting its agent and opening its session count against
        // it. A value the host delivers meanwhile waits for the first turn.
        let opening = Instant::now();
        let deadline = config
            .timeout_ms
            .map(|ms| opening + Duration::from_millis(ms));
        let mut deferred = Vec::new();
        // Before the node opens a session, the thread is recorded as taken,
        // durably: a node with no session to resume records the loss, and
        // one resuming a session records that session as untouched (held,
        // if the agent last said so), since `session/resume` moves nothing.
        // Such a node records the loss once its session is open, durably
        // and before its first prompt, so a run that crashes before then
        // resumes the session, and one that crashes later does not resume a
        // conversation the node may already have moved. The node records
        // the session it keeps once its turns are done. A claim that is not
        // written (cancelled, timed out, refused) leaves the loss to the
        // wrapper's record, unless it was not cancelled and the agent said
        // the session was held: the node then keeps that session.
        let mut claimed_untouched: Option<String> = None;
        if config.backend == AgentBackend::Acp
            && retain_thread
            && let Some(thread) = &resolved.thread
        {
            // The take already lost the thread in the run's sessions.
            let claim = claim_acp_thread(
                &ctx.logs,
                ctx.firing,
                ctx.attempt,
                &config.node,
                thread,
                acp_agent.as_deref(),
                acp_resume
                    .as_deref()
                    .map(|session| (session, acp_held, acp_cost)),
            );
            let claim = async {
                match deadline {
                    Some(deadline) => timeout_at(time::Instant::from_std(deadline), claim)
                        .await
                        .ok(),
                    None => Some(claim.await),
                }
            };
            let claimed = unless_cancelled(&mut ctx.control, &mut deferred, claim).await;
            // A claim not written leaves a held session untouched: the
            // thread keeps it, as after any other failure to open it.
            if matches!(claimed, Some(None | Some(Err(_))))
                && acp_held
                && let (Some(agent), Some(session)) = (&acp_agent, &acp_resume)
            {
                let kept = AcpThread {
                    session: session.clone(),
                    agent:   agent.clone(),
                    cost:    acp_cost,
                };
                keep_untouched_acp_thread(
                    ctx,
                    sessions.as_deref(),
                    &config.node,
                    thread,
                    kept,
                    true,
                )
                .await;
                // The thread's record is the kept session, not a loss.
                *recorded = true;
            }
            match claimed {
                None => return Outcome::cancelled(),
                Some(None) => {
                    return fail(
                        format!(
                            "the thread `{thread}` could not be recorded as taken within the \
                             node's timeout"
                        ),
                        RETRY_REQUESTED_CLASS,
                    );
                }
                Some(Some(Err(error))) => {
                    return fail(
                        format!(
                            "the thread `{thread}` could not be recorded as taken before its \
                             session was opened: {error}"
                        ),
                        RETRY_REQUESTED_CLASS,
                    );
                }
                Some(Some(Ok(()))) => {
                    *recorded = true;
                    if acp_resume.is_some() {
                        claimed_untouched = Some(thread.clone());
                    }
                }
            }
        }
        // A session claimed untouched and not held is recorded held, with
        // the claim's identity, if the agent says so while the node opens it.
        let held_record = claimed_untouched.as_ref().and_then(|thread| {
            Some(untouched_session_event(
                ctx.firing,
                ctx.attempt,
                &config.node,
                thread,
                acp_agent.as_deref()?,
                acp_resume.as_deref()?,
                true,
                acp_cost,
            ))
        });
        let acp = AcpOpen {
            resume: acp_resume.as_deref(),
            held: acp_held,
            deadline,
            deferred,
            held_record,
            cost: acp_cost,
        };
        let open = Box::pin(Session::open(&config, ctx, resume, acp));
        let opened = open.await;
        if config.backend == AgentBackend::Acp {
            match &opened {
                Ok(session) => {
                    let resumed = matches!(session.acp_session(), Some((_, Opened::Resumed)));
                    // A conversation the agent could not resume is lost: the
                    // new session starts from the preamble.
                    if acp_resume.is_some() && !resumed {
                        resolved = config.resolve(true);
                    }
                    record_thread(ctx, &config, &resolved, resumed).await;
                    continued = resumed;
                }
                // The agent said the session the node was to resume was
                // still held, in this node or an earlier one, and the node
                // failed before it opened the session (any way but a
                // cancel): a session is moved only by a prompt, and the node
                // sent none, so the thread keeps the session, and a retry or
                // the next node asks for it again rather than starting a new
                // one while something may still be moving it.
                Err(error)
                    if matches!(error, AgentError::SessionHeld(_))
                        || (acp_held && !matches!(error, AgentError::Cancelled)) =>
                {
                    record_thread(ctx, &config, &resolved, false).await;
                    if let (Some(agent), Some(session), Some(thread)) =
                        (&acp_agent, &acp_resume, &resolved.thread)
                    {
                        let kept = AcpThread {
                            session: session.clone(),
                            agent:   agent.clone(),
                            cost:    acp_cost,
                        };
                        keep_untouched_acp_thread(
                            ctx,
                            sessions.as_deref(),
                            &config.node,
                            thread,
                            kept,
                            true,
                        )
                        .await;
                    }
                }
                // Any other failure loses the conversation like any failed
                // node; the thread event says the node read it as lost. A
                // claim that recorded the session untouched is followed by
                // the loss.
                Err(_) => {
                    if acp_resume.is_some() {
                        resolved = config.resolve(true);
                    }
                    record_thread(ctx, &config, &resolved, false).await;
                    if let Some(thread) = &claimed_untouched {
                        keep_acp_thread(
                            ctx,
                            sessions.as_deref(),
                            &config.node,
                            thread,
                            acp_agent.as_deref(),
                            None,
                        )
                        .await;
                    }
                }
            }
        }
        let mut session = match opened {
            Ok(session) => session,
            Err(AgentError::Cancelled) => return Outcome::cancelled(),
            Err(AgentError::Failed { class, message }) => return fail(message, &class),
            Err(AgentError::SessionHeld(message)) => return fail(message, RETRY_REQUESTED_CLASS),
            Err(AgentError::Model(failure)) => return fail(failure.to_string(), &failure.class()),
        };
        // The session is open and not yet prompted: the loss is recorded,
        // durably, before the first prompt can move it.
        if let Some(thread) = &claimed_untouched
            && let Some(failed) = record_opened(
                ctx,
                &config,
                acp_agent.as_deref(),
                thread,
                deadline,
                &mut session,
            )
            .await
        {
            let resumed = session.acp_session().map(|(id, opened)| {
                matches!(opened, Opened::Resumed).then(|| AcpThread {
                    session: id.to_owned(),
                    agent:   acp_agent.clone().unwrap_or_default(),
                    // The cost it was resumed at: the node reports no
                    // usage, so what the agent reported since is the next
                    // node's to report.
                    cost:    acp_cost,
                })
            });
            let _ = session
                .shutdown(ShutdownReason::Error, ctx.env.grace())
                .await;
            // The session was never prompted. A resumed one stays on the
            // thread, as a cancel aside; a new one replaced a conversation
            // the agent would not resume, which is lost.
            return match (failed, resumed.flatten()) {
                (Opening::Cancelled, _) => {
                    keep_acp_thread(
                        ctx,
                        sessions.as_deref(),
                        &config.node,
                        thread,
                        acp_agent.as_deref(),
                        None,
                    )
                    .await;
                    Outcome::cancelled()
                }
                (Opening::Failed(message), Some(kept)) => {
                    keep_untouched_acp_thread(
                        ctx,
                        sessions.as_deref(),
                        &config.node,
                        thread,
                        kept,
                        false,
                    )
                    .await;
                    fail(message, RETRY_REQUESTED_CLASS)
                }
                (Opening::Failed(message), None) => {
                    keep_acp_thread(
                        ctx,
                        sessions.as_deref(),
                        &config.node,
                        thread,
                        acp_agent.as_deref(),
                        None,
                    )
                    .await;
                    fail(message, RETRY_REQUESTED_CLASS)
                }
            };
        }
        let mut turns = 0;
        let prompt =
            config.session_prompt(resolved.fidelity, &run_id, &contract, message, continued);
        let result = Box::pin(run_session(
            &config,
            prompt,
            &contract,
            ctx,
            &mut session,
            &mut turns,
        ))
        .await;
        // The route the plan reached, after any failover Pebble ran.
        let plan = session.plan().unwrap_or(plan);
        let reason = match &result {
            Ok(_) => ShutdownReason::Completed,
            Err(AgentError::Cancelled) => ShutdownReason::Cancelled,
            Err(_) => ShutdownReason::Error,
        };
        // The conversation outlives the node only through its export, taken
        // before the agent shuts down; a failed node discards it.
        if config.backend == AgentBackend::Api
            && retain_thread
            && let (Some(thread), Some(sessions)) = (&resolved.thread, &sessions)
        {
            if let (Ok(_), Some(export)) = (&result, session.export()) {
                sessions.retain(thread, Retained {
                    export,
                    node: config.node.clone(),
                    selector: plan.original().selector(),
                    uses: thread_uses + 1,
                    plan: plan.clone(),
                });
            } else {
                // A native node never touches an ACP session: a held one the
                // thread holds (in this process, or in the log of a run
                // resumed after a crash) is not its to lose.
                let spare = |found: &AcpLookup| sessions::held_for(found, None);
                let _ = sessions::lose_acp_thread(ctx, Some(sessions), thread, spare);
            }
        }
        // An ACP conversation outlives the node in the agent's own files; the
        // thread keeps its session, and the log records it for a restarted
        // run. A failed node loses the thread.
        if let Some(agent) = &acp_agent
            && retain_thread
            && let Some(thread) = &resolved.thread
            && let (Ok(_), Some((id, _))) = (&result, session.acp_session())
        {
            let session = AcpThread {
                session: id.to_owned(),
                agent:   agent.clone(),
                cost:    session.acp_cost(),
            };
            keep_acp_thread(
                ctx,
                sessions.as_deref(),
                &config.node,
                thread,
                Some(agent),
                Some(session),
            )
            .await;
        }
        let shutdown = session.shutdown(reason, ctx.env.grace()).await;
        let result = match result {
            Ok(stage) => shutdown.map(|()| stage),
            Err(error) => Err(error),
        };
        let mut outcome = match result {
            Ok(mut stage) => {
                if let Some(store) = ctx.capability::<OutputStore>() {
                    blobs::offload_updates(&mut stage.context_updates, store.0.as_ref()).await;
                }
                stage
                    .with_routing(routes.clone(), kv.clone())
                    .with_retries(on_retries_exhausted, final_attempt)
                    .into_outcome(&config.node)
            }
            Err(AgentError::Cancelled) => Outcome::cancelled(),
            Err(AgentError::Failed { class, message }) => fail(message, &class),
            Err(AgentError::SessionHeld(message)) => fail(message, RETRY_REQUESTED_CLASS),
            Err(AgentError::Model(failure)) => fail(failure.to_string(), &failure.class()),
        };
        // Keep successful writes even when a later response or shutdown fails.
        // The final outcome is what replay and the next stage's preamble read.
        let files = session.take_files_touched();
        if !files.is_empty() {
            outcome.output["files_touched"] = json!(files);
        }
        let custom = session.metrics(turns);
        outcome.metrics = Metrics {
            duration_ms: Some(u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)),
            custom,
            ..Metrics::default()
        };
        outcome
    }
}

/// Record how the node's fidelity and thread resolved ([`THREAD_EVENT`]).
/// `reused` says the node continues the thread's conversation.
async fn record_thread(ctx: &StepCtx, config: &AgentConfig, resolved: &Resolved, reused: bool) {
    let _ = ctx
        .logs
        .send(ir::StepEvent::Custom(json!({
            "kind": THREAD_EVENT,
            "node": config.node,
            "firing": ctx.firing,
            "attempt": ctx.attempt,
            "fidelity": resolved.fidelity.as_str(),
            "fidelity_source": resolved.fidelity_source.as_str(),
            "thread": resolved.thread,
            "thread_source": resolved.thread_source.map(Source::as_str),
            "reused": reused,
            "backend": match config.backend { AgentBackend::Api => "api", AgentBackend::Acp => "acp" },
        })))
        .await;
}

/// Record the conversation an ACP node leaves on a `full` thread: `kept`
/// is the session a later node may resume, `None` the thread's loss (also
/// recorded before the node touches its session, so a crash loses it).
/// `agent` is `None` when the node's command never parsed. The run's
/// record serves later nodes; the [`ACP_SESSION_EVENT`] serves a restarted
/// run.
async fn keep_acp_thread(
    ctx: &StepCtx,
    sessions: Option<&SessionService>,
    node: &str,
    thread: &str,
    agent: Option<&str>,
    kept: Option<AcpThread>,
) {
    if let Some(sessions) = sessions {
        if let Some(kept) = &kept {
            sessions.retain_acp(thread, kept.clone());
        } else {
            // The node took the thread before it lost it: a held session the
            // thread holds now is one another node kept since, which this
            // node never saw, and the thread keeps it, with that node's
            // record of it.
            let spare = |found: &AcpLookup| sessions::held_for(found, None);
            if sessions
                .lose_acp(thread, spare, || AcpLookup::Unused)
                .is_none()
            {
                return;
            }
        }
    }
    let session = kept.as_ref().map(|kept| kept.session.as_str());
    let mut event = acp_session_event(ctx.firing, ctx.attempt, node, thread, agent, session);
    if let (ir::StepEvent::Custom(value), Some(cost)) =
        (&mut event, kept.as_ref().and_then(|kept| kept.cost))
    {
        value[ACP_SESSION_COST] = json!(cost);
    }
    let _ = ctx.logs.send(event).await;
}

/// The thread keeps `kept`, a session the node never prompted; the next
/// node resumes it, as held when `held` (the agent said it still held it).
/// The record says so (`untouched`), so a run resumed after a crash
/// resumes the session even in this node's firing, which otherwise reads
/// its own record as a session it may have moved. The node's claim already
/// recorded the session untouched, so a store that cannot write this
/// record in the grace period still leaves the session on the thread.
async fn keep_untouched_acp_thread(
    ctx: &StepCtx,
    sessions: Option<&SessionService>,
    node: &str,
    thread: &str,
    kept: AcpThread,
    held: bool,
) {
    if let Some(sessions) = sessions {
        if held {
            sessions.retain_held_acp(thread, kept.clone());
        } else {
            sessions.retain_acp(thread, kept.clone());
        }
    }
    let event = untouched_session_event(
        ctx.firing,
        ctx.attempt,
        node,
        thread,
        &kept.agent,
        &kept.session,
        held,
        kept.cost,
    );
    let _ = time::timeout(ctx.env.grace(), ctx.logs.send_acked(event)).await;
}

/// How recording an opened session as no longer untouched failed.
enum Opening {
    Cancelled,
    Failed(String),
}

/// Record, durably and within the node's timeout, that the node opened its
/// session on `thread` and may now move it (a loss event); `None` once
/// written. Values the host delivers meanwhile wait for `session`'s first
/// turn.
async fn record_opened(
    ctx: &mut StepCtx,
    config: &AgentConfig,
    agent: Option<&str>,
    thread: &str,
    deadline: Option<Instant>,
    session: &mut Session,
) -> Option<Opening> {
    let write = claim_acp_thread(
        &ctx.logs,
        ctx.firing,
        ctx.attempt,
        &config.node,
        thread,
        agent,
        None,
    );
    let write = async {
        match deadline {
            Some(deadline) => timeout_at(time::Instant::from_std(deadline), write)
                .await
                .ok(),
            None => Some(write.await),
        }
    };
    let mut deferred = Vec::new();
    let written = unless_cancelled(&mut ctx.control, &mut deferred, write).await;
    session.defer(deferred);
    match written {
        None => Some(Opening::Cancelled),
        Some(Some(Ok(()))) => None,
        Some(None) => Some(Opening::Failed(format!(
            "the thread `{thread}` could not be recorded as opened within the node's timeout"
        ))),
        Some(Some(Err(error))) => Some(Opening::Failed(format!(
            "the thread `{thread}` could not be recorded as opened before its first prompt: \
             {error}"
        ))),
    }
}

/// The run's stores' record that the thread is taken, which a run resumed
/// after a crash reads: the node opens its session only once it is written.
/// It is a loss event, or, for a node resuming `untouched` (the session,
/// and whether the agent last said it held it), that session untouched.
/// The caller marks the thread lost in the run first.
async fn claim_acp_thread(
    logs: &ProgressSender,
    firing: FiringId,
    attempt: Attempt,
    node: &str,
    thread: &str,
    agent: Option<&str>,
    untouched: Option<(&str, bool, Option<u64>)>,
) -> Result<(), ProgressError> {
    let event = match (agent, untouched) {
        (Some(agent), Some((session, held, cost))) => {
            untouched_session_event(firing, attempt, node, thread, agent, session, held, cost)
        }
        _ => acp_session_event(firing, attempt, node, thread, agent, None),
    };
    logs.send_acked(event).await
}

/// What an ACP node's take of its thread found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Took {
    /// The thread was already lost, or another node held it taken.
    Lost,
    /// A session to resume, or a thread nobody had used: the node's take
    /// lost it in the run's sessions and recorded nothing.
    Session,
}

/// An [`ACP_SESSION_EVENT`] for `session`, which the node has not prompted
/// (`untouched`), and which the agent last said it still held (`held`).
fn untouched_session_event(
    firing: FiringId,
    attempt: Attempt,
    node: &str,
    thread: &str,
    agent: &str,
    session: &str,
    held: bool,
    cost: Option<u64>,
) -> ir::StepEvent {
    let mut event = acp_session_event(firing, attempt, node, thread, Some(agent), Some(session));
    if let ir::StepEvent::Custom(value) = &mut event {
        value["untouched"] = json!(true);
        value["held"] = json!(held);
        if let Some(cost) = cost {
            value[ACP_SESSION_COST] = json!(cost);
        }
    }
    event
}

/// `agent` is the command's identity, its program and arguments as JSON
/// text; the event holds the array itself.
fn acp_session_event(
    firing: FiringId,
    attempt: Attempt,
    node: &str,
    thread: &str,
    agent: Option<&str>,
    session: Option<&str>,
) -> ir::StepEvent {
    let agent = agent.and_then(|agent| serde_json::from_str::<serde_json::Value>(agent).ok());
    ir::StepEvent::Custom(json!({
        "kind": ACP_SESSION_EVENT,
        "node": node,
        "firing": firing,
        "attempt": attempt,
        "thread": thread,
        "agent": agent,
        "session": session,
    }))
}

async fn run_session(
    config: &AgentConfig,
    mut prompt: Prompt,
    contract: &Contract,
    ctx: &mut StepCtx,
    session: &mut Session,
    turn_count: &mut u64,
) -> Result<Stage, AgentError> {
    let mut repairs = 0_u64;
    // Each turn is marked live for the control service while it runs, so a
    // host's interrupt finds it; a driver built outside the coordinator has
    // no identity, and a host without the capability never interrupts.
    let turns = ctx.capability::<LiveTurns>();
    let execution = ctx
        .capability::<ExecutionIdentity>()
        .map(|identity| identity.execution);
    let (outcome, text) = loop {
        // Every turn, the repair turns included, runs on the same plan: a
        // provider-local failure moves the conversation to the next route,
        // inside Pebble, and the session reports the move.
        let live = match (&turns, execution) {
            (Some(turns), Some(execution)) => Some(turns.begin(execution, ctx.firing)),
            _ => None,
        };
        let text = session
            .prompt(
                prompt,
                &mut ctx.control,
                ctx.env.grace(),
                config.timeout_ms.map(Duration::from_millis),
            )
            .await;
        drop(live);
        let text = text?;
        ctx.log(LogStream::Stdout, text.clone()).await;
        *turn_count += 1;
        match validate(contract, &text) {
            Ok(parsed) => break (parsed, text),
            Err(problem) if repairs < config.output_retries => {
                repairs += 1;
                ctx.log(
                        LogStream::Stderr,
                        format!("the response does not meet the output contract ({problem}); repair turn {repairs}"),
                    )
                    .await;
                prompt = Prompt::Generated(repair_message(&problem));
            }
            Err(problem) => {
                return Err(AgentError::failed(
                    "bad_output",
                    format!(
                        "the response did not meet the output contract after {repairs} repair turn(s): {problem}"
                    ),
                ));
            }
        }
    };

    let mut stage = Stage::new(StageOutcome::Succeeded, config.on_failure);
    stage.output.insert("text".into(), json!(text));
    stage.output.insert("turns".into(), json!(turn_count));
    stage.context_updates.insert(
        SmolStr::new(format!("response.{}", config.node)),
        json!(text),
    );
    // Fabro keeps the first 200 characters in `last_response`.
    let excerpt: String = text.chars().take(200).collect();
    stage
        .context_updates
        .insert(SmolStr::new("last_response"), json!(excerpt));
    stage
        .context_updates
        .insert(SmolStr::new("last_stage"), json!(config.node));
    match outcome {
        Parsed::Directive(directive) => directive.apply_to(&mut stage),
        Parsed::Structured(value) => {
            stage.output.insert("structured".into(), value.clone());
            stage
                .context_updates
                .insert(SmolStr::new(format!("output.{}", config.node)), value);
        }
        Parsed::Plain => {}
    }
    Ok(stage)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_default_command_gets_the_workflow_secrets() {
        let config: AgentConfig = serde_json::from_value(json!({
            "label": "a",
            "node": "a",
            "backend": "acp",
            "env": {"TOKEN": {"$secret": "REVIEW_TOKEN"}},
        }))
        .expect("config");
        let command = config.command_or(Some("agent --acp")).expect("command");
        assert_eq!(command.program, "agent");
        assert_eq!(
            command.env,
            BTreeMap::from([("TOKEN".into(), EnvValue::Secret("REVIEW_TOKEN".into()))])
        );
        assert!(config.command_or(None).is_err());
    }
}
