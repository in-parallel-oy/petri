//! Retained native sessions: the run-scoped map from a resolved Fabro thread
//! to the conversation a later node may continue.
//!
//! A node at effective `full` fidelity with a resolved thread takes the
//! thread's retained session, continues it, and puts it back when it
//! succeeds. Any other node starts fresh. A failed node discards the
//! session, as Fabro does ("on error, discard the session"). Pebble owns the
//! conversation: what is retained is its warm export
//! (`CodingAgentExport`), taken after the node's last prompt and before the
//! predecessor agent shut down, so nothing live outlives the step that
//! opened it and the workspace can be released without a teardown here.
//! The successor rebinds its event sink, human input, tool middleware and
//! metrics when it resumes from the export.
//!
//! An ACP agent keeps its conversation itself, in the scope (codex-acp under
//! `~/.codex`, claude-agent-acp under `~/.claude`), and resumes it by id. What
//! a thread retains for it is that id and the agent that owns it
//! ([`AcpThread`]); a later node on the thread running the same agent
//! resumes the session, any other agent starts fresh. A failed node loses
//! the thread, as on the native backend. Each ACP node on a thread records
//! the session it leaves (`ACP_SESSION_EVENT`), so a restarted run resumes
//! the conversation from its log instead of losing it: the agent's own
//! files outlive the run's process.

use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, MutexGuard, PoisonError};

use pebble_coding_agent::CodingAgentExport;
use runtime::driver::{RecoveredRun, ResumeInfo};
use runtime::engine::Event;
use serde_json::json;
use steps::StepCtx;

use crate::agent::{ACP_SESSION_COST, ACP_SESSION_EVENT, THREAD_EVENT};
use crate::fallback::Plan;

/// A resume loses the in-memory exports, including threads used by stages
/// that already finished. Their thread events survive in the execution log,
/// as do the sessions ACP nodes on the thread kept, which a native node
/// cannot continue either. An execution that follows other work of a
/// recovered run cannot see that work's threads, so for it every thread the
/// run's sessions do not hold is lost; the caller consults this only then.
pub(crate) fn lost_on_resume(ctx: &StepCtx, thread: &str) -> bool {
    recovered(ctx)
        || ctx
            .capability::<ResumeInfo>()
            .is_some_and(|resume| had_conversation_in_log(resume.log.events(), thread))
}

/// Whether the node's execution follows other work of a run recovered from
/// storage (see [`RecoveredRun`]). Threads carry across a run's executions
/// and invocations in memory, which an earlier process held; the
/// execution's own log shows only its own use of them. Callers consult this
/// only once the run's sessions have no record of the thread.
fn recovered(ctx: &StepCtx) -> bool {
    ctx.capability::<RecoveredRun>().is_some()
}

/// Whether any node on `thread` among `events` had a conversation on it.
fn had_conversation_in_log<'a>(mut events: impl Iterator<Item = &'a Event>, thread: &str) -> bool {
    events.any(|event| thread_record(event, thread).is_some())
}

/// What `event` says about `thread`'s conversation, if anything.
enum ThreadRecord<'a> {
    /// A native node had a conversation on the thread.
    Native,
    /// An ACP node's record of the session it left (`null` when lost).
    Acp(&'a ir::Value),
}

fn thread_record<'a>(event: &'a Event, thread: &str) -> Option<ThreadRecord<'a>> {
    let Event::StepProgressRecorded {
        ev: ir::StepEvent::Custom(value),
        ..
    } = event
    else {
        return None;
    };
    if value["thread"].as_str() != Some(thread) {
        return None;
    }
    if value["kind"] == ACP_SESSION_EVENT {
        return Some(ThreadRecord::Acp(value));
    }
    (value["kind"] == THREAD_EVENT
        && value["backend"] == "api"
        && (value["fidelity"] == "full" || value["fidelity_source"] == "resume"))
        .then_some(ThreadRecord::Native)
}

/// An ACP thread's conversation: the agent's root session, which the agent
/// keeps in the scope, and the agent that owns it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AcpThread {
    pub session: String,
    /// The agent command, program and arguments ([`AgentCommand::identity`]).
    ///
    /// [`AgentCommand::identity`]: crate::acp::AgentCommand::identity
    pub agent:   String,
    /// The session's cumulative cost, in USD micros, as the agent last
    /// reported it (`usage_update.cost` is the session's whole, not a
    /// turn's): a node resuming the session reports only what it adds.
    pub cost:    Option<u64>,
}

/// What a thread holds for an ACP node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AcpLookup {
    /// A conversation to resume.
    Kept(AcpThread),
    /// A conversation to resume that the agent last said it still held, and
    /// no node has opened since: opening it never falls back to a new
    /// session.
    Held(AcpThread),
    /// The thread had a conversation and lost it: the node degrades.
    Lost,
    /// The thread has not had a conversation yet.
    Unused,
}

/// The ACP conversation a node on `thread` continues: the run's own record
/// first, then, in a restarted run, the last [`ACP_SESSION_EVENT`] the log
/// holds for the thread.
pub(crate) fn acp_thread(
    ctx: &StepCtx,
    sessions: Option<&SessionService>,
    thread: &str,
) -> AcpLookup {
    match sessions.and_then(|sessions| sessions.peek_acp(thread)) {
        Some(found) => found,
        None => acp_thread_from_log(ctx, thread),
    }
}

/// Lose the thread for a node that failed without recording what it leaves
/// it, unless `spare` says to keep what the thread holds (a session the
/// agent said it still held, which the node never touched). Decided and
/// done in one step, so a session another node keeps meanwhile is never
/// lost on a stale reading. `None` when the thread was spared; otherwise
/// whether it held anything but a loss before.
pub(crate) fn lose_acp_thread(
    ctx: &StepCtx,
    sessions: Option<&SessionService>,
    thread: &str,
    spare: impl FnOnce(&AcpLookup) -> bool,
) -> Option<bool> {
    if let Some(sessions) = sessions {
        return sessions.lose_acp(thread, spare, || acp_thread_from_log(ctx, thread));
    }
    let found = acp_thread(ctx, None, thread);
    (!spare(&found)).then_some(found != AcpLookup::Lost)
}

/// Whether `found` is a held session for `agent` (any, when unknown).
pub(crate) fn held_for(found: &AcpLookup, agent: Option<&str>) -> bool {
    matches!(found, AcpLookup::Held(kept) if agent.is_none_or(|agent| agent == kept.agent))
}

/// The thread's conversation as the log has it, for a thread the run's own
/// sessions have no record of.
fn acp_thread_from_log(ctx: &StepCtx, thread: &str) -> AcpLookup {
    let found = ctx
        .capability::<ResumeInfo>()
        .map_or(AcpLookup::Unused, |resume| {
            acp_thread_in_log(resume.log.events(), thread, &json!(ctx.firing))
        });
    match found {
        AcpLookup::Unused if recovered(ctx) => AcpLookup::Lost,
        found => found,
    }
}

/// Take the ACP conversation a node on `thread` continues, as
/// [`acp_thread`] finds it, and mark the thread lost in one step: a node
/// running at the same time on the thread, in a parallel branch, finds it
/// lost and starts its own session, as a native node finds nothing to take,
/// rather than resume the same session alongside it. The node puts back
/// what it leaves the thread once it is done.
pub(crate) fn take_acp_thread(
    ctx: &StepCtx,
    sessions: Option<&SessionService>,
    thread: &str,
) -> AcpLookup {
    match sessions {
        Some(sessions) => sessions.take_acp(thread, || acp_thread_from_log(ctx, thread)),
        None => acp_thread(ctx, None, thread),
    }
}

/// The thread's last record among `events`. An [`ACP_SESSION_EVENT`] with a
/// session and its agent is a conversation to resume; a `null` session is
/// one the thread lost. So is one this firing kept itself, before a crash
/// re-dispatched it (the conversation already holds its turns), and so is a
/// native node's conversation after it, which no ACP agent holds.
fn acp_thread_in_log<'a>(
    events: impl Iterator<Item = &'a Event>,
    thread: &str,
    firing: &ir::Value,
) -> AcpLookup {
    match events
        .filter_map(|event| thread_record(event, thread))
        .last()
    {
        None => AcpLookup::Unused,
        Some(ThreadRecord::Native) => AcpLookup::Lost,
        // A firing's own record is a session it may have moved, unless it
        // says the firing never prompted it (`untouched`): its claim, or a
        // session it failed to open.
        Some(ThreadRecord::Acp(value))
            if &value["firing"] == firing && value["untouched"] != json!(true) =>
        {
            AcpLookup::Lost
        }
        Some(ThreadRecord::Acp(value)) => match (value["session"].as_str(), agent_of(value)) {
            (Some(session), Some(agent)) => {
                let kept = AcpThread {
                    session: session.to_owned(),
                    agent,
                    cost: value[ACP_SESSION_COST].as_u64(),
                };
                // An `untouched` record without `held` is an earlier
                // version's, which wrote one only for a held session.
                let held = match value.get("held") {
                    Some(held) => *held == json!(true),
                    None => value["untouched"] == json!(true),
                };
                if held {
                    AcpLookup::Held(kept)
                } else {
                    AcpLookup::Kept(kept)
                }
            }
            _ => AcpLookup::Lost,
        },
    }
}

/// The agent identity an [`ACP_SESSION_EVENT`] names: its program and
/// arguments as a JSON array, compared in their compact JSON text.
fn agent_of(value: &ir::Value) -> Option<String> {
    match &value["agent"] {
        agent @ ir::Value::Array(_) => Some(agent.to_string()),
        _ => None,
    }
}

/// One retained conversation.
pub struct Retained {
    pub export:   CodingAgentExport,
    /// The node that last used it, for events.
    pub node:     String,
    /// The route the thread was requested on (the plan's original),
    /// `provider/model`, for the warning when a later node names another
    /// model.
    pub selector: String,
    /// How many nodes have used this thread.
    pub uses:     u32,
    /// The thread's fallback plan, at the position reached: a later node
    /// continues on the route the thread runs on and never activates that
    /// route's own chain.
    pub plan:     Plan,
}

/// The run's retained sessions by thread id. Registered as a capability by
/// [`crate::register`] through a per-run provisioner.
#[derive(Default)]
pub struct SessionService {
    retained: Mutex<HashMap<String, Retained>>,
    /// The ACP conversations by thread.
    acp:      Mutex<HashMap<String, AcpThread>>,
    /// Threads whose conversation existed and was discarded: a later node on
    /// the thread degrades `full` to `summary:high`.
    lost:     Mutex<HashSet<String>>,
    /// Threads that have had a conversation, on either backend. A node
    /// continues only what its own backend holds for the thread; any other
    /// history is lost to it.
    used:     Mutex<HashSet<String>>,
    /// Threads whose ACP session the agent last said was still held, which
    /// no node has touched since: a node resuming it never falls back to a
    /// new session the earlier one may still be moving.
    held:     Mutex<HashSet<String>>,
    /// Held while a node takes a thread's ACP conversation, so two nodes
    /// cannot both take it.
    taking:   Mutex<()>,
}

impl SessionService {
    pub fn new() -> Self {
        Self::default()
    }

    /// Take the thread's retained session. The caller owns it until it
    /// puts it back with [`SessionService::retain`]; a caller that fails
    /// simply does not, which disposes of it.
    pub fn take(&self, thread: &str) -> Option<Retained> {
        let _taking = self.taking();
        self.retained
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(thread)
    }

    /// Keep the session for the next node on this thread. An ACP session
    /// the thread held no longer has this node's turns.
    pub fn retain(&self, thread: &str, retained: Retained) {
        let _taking = self.taking();
        self.retained
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(thread.to_owned(), retained);
        self.acp
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(thread);
        self.held
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(thread);
        self.settle(thread);
    }

    /// The thread has a conversation again.
    /// `used` is set before `lost` is cleared: a native node reading
    /// [`SessionService::lost`] meanwhile finds the thread lost, as it was
    /// before and is after, never neither.
    fn settle(&self, thread: &str) {
        self.used
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(thread.to_owned());
        self.lost
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(thread);
    }

    /// The thread's ACP conversation, which a later node running the same
    /// agent resumes. It stays recorded: the agent, not the run, holds it.
    pub fn acp(&self, thread: &str) -> Option<AcpThread> {
        self.acp
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(thread)
            .cloned()
    }

    /// What the run's own sessions hold for the thread's ACP conversation:
    /// `None` when they have no record of the thread.
    fn acp_lookup(&self, thread: &str) -> Option<AcpLookup> {
        if let Some(kept) = self.acp(thread) {
            return Some(if self.held(thread) {
                AcpLookup::Held(kept)
            } else {
                AcpLookup::Kept(kept)
            });
        }
        self.lost(thread).then_some(AcpLookup::Lost)
    }

    /// Take the thread's ACP conversation (`in_log` says what it is when
    /// the sessions have no record of the thread) and mark the thread lost,
    /// in one step: whoever takes it next finds it lost until the taker
    /// puts back what it leaves the thread.
    pub(crate) fn take_acp(&self, thread: &str, in_log: impl FnOnce() -> AcpLookup) -> AcpLookup {
        let _taking = self.taking();
        let found = self.acp_lookup(thread).unwrap_or_else(in_log);
        self.lose(thread);
        found
    }

    /// What the run's own sessions hold for the thread's ACP conversation,
    /// read under the take's lock so it is never a change half made.
    fn peek_acp(&self, thread: &str) -> Option<AcpLookup> {
        let _taking = self.taking();
        self.acp_lookup(thread)
    }

    /// Lose the thread unless `spare` keeps what it holds, deciding and
    /// losing in one step. `None` when spared; otherwise whether the thread
    /// held anything but a loss before.
    pub(crate) fn lose_acp(
        &self,
        thread: &str,
        spare: impl FnOnce(&AcpLookup) -> bool,
        in_log: impl FnOnce() -> AcpLookup,
    ) -> Option<bool> {
        let _taking = self.taking();
        let found = self.acp_lookup(thread).unwrap_or_else(in_log);
        if spare(&found) {
            return None;
        }
        self.lose(thread);
        Some(found != AcpLookup::Lost)
    }

    /// Every change to what a thread holds, and every take, runs under this
    /// lock: a take never sees a change half made (a held session without
    /// its held mark, say).
    fn taking(&self) -> MutexGuard<'_, ()> {
        self.taking.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Keep the ACP conversation for the next node on this thread. A native
    /// export the thread held no longer has this node's turns.
    pub fn retain_acp(&self, thread: &str, kept: AcpThread) {
        let _taking = self.taking();
        self.keep_acp(thread, kept, false);
    }

    /// Keep an ACP session the agent still held, which the node therefore
    /// never touched: the next node resumes it as held.
    pub fn retain_held_acp(&self, thread: &str, kept: AcpThread) {
        let _taking = self.taking();
        self.keep_acp(thread, kept, true);
    }

    fn keep_acp(&self, thread: &str, kept: AcpThread, held: bool) {
        self.acp
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(thread.to_owned(), kept);
        self.retained
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(thread);
        let mut held_threads = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        if held {
            held_threads.insert(thread.to_owned());
        } else {
            held_threads.remove(thread);
        }
        drop(held_threads);
        self.settle(thread);
    }

    /// Whether the agent last said the thread's ACP session was still held.
    pub fn held(&self, thread: &str) -> bool {
        self.held
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains(thread)
    }

    /// The thread's conversation was discarded (the node failed or was
    /// cancelled), whichever backend held it: a native export no longer has
    /// the failed node's turns either.
    pub fn mark_lost(&self, thread: &str) {
        let _taking = self.taking();
        self.lose(thread);
    }

    fn lose(&self, thread: &str) {
        self.acp
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(thread);
        self.retained
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(thread);
        self.held
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(thread);
        self.lost
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(thread.to_owned());
    }

    /// Whether the thread had a conversation that is gone, or one that a
    /// node finding nothing of its own backend's to continue cannot.
    pub fn lost(&self, thread: &str) -> bool {
        self.lost
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains(thread)
            || self
                .used
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .contains(thread)
    }

    /// How many nodes have used the thread so far.
    pub fn uses(&self, thread: &str) -> u32 {
        self.retained
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(thread)
            .map_or(0, |r| r.uses)
    }

    /// The threads with a retained session, for inspection.
    pub fn threads(&self) -> Vec<String> {
        let mut out: Vec<String> = self
            .retained
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .keys()
            .cloned()
            .collect();
        out.sort();
        out
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Barrier;
    use std::thread;

    use ir::FiringId;
    use serde_json::json;

    use super::*;

    fn progress(value: ir::Value) -> Event {
        Event::StepProgressRecorded {
            firing: FiringId::new(1),
            ev:     ir::StepEvent::Custom(value),
        }
    }

    fn acp_session_by(firing: u64, thread: &str, session: Option<&str>) -> Event {
        progress(json!({
            "kind": ACP_SESSION_EVENT,
            "node": "work",
            "firing": firing,
            "attempt": 1,
            "thread": thread,
            "agent": ["codex-acp"],
            "session": session,
        }))
    }

    fn acp_session(thread: &str, session: Option<&str>) -> Event {
        acp_session_by(1, thread, session)
    }

    fn native(thread: &str) -> Event {
        progress(json!({
            "kind": THREAD_EVENT,
            "backend": "api",
            "thread": thread,
            "fidelity": "full",
        }))
    }

    /// The firing looking the thread up, which kept nothing itself.
    fn later() -> ir::Value {
        json!(9)
    }

    fn kept(session: &str) -> AcpLookup {
        AcpLookup::Kept(AcpThread {
            session: session.into(),
            agent:   json!(["codex-acp"]).to_string(),
            cost:    None,
        })
    }

    #[test]
    fn a_restarted_run_takes_the_threads_last_acp_session() {
        let events = [
            acp_session("session", Some("s-1")),
            acp_session("other", Some("o-1")),
            progress(json!({ "kind": THREAD_EVENT, "thread": "session" })),
            acp_session("session", Some("s-2")),
        ];
        assert_eq!(
            acp_thread_in_log(events.iter(), "session", &later()),
            kept("s-2")
        );
        assert_eq!(
            acp_thread_in_log(events.iter(), "unused", &later()),
            AcpLookup::Unused
        );
    }

    #[test]
    fn a_thread_whose_last_acp_node_failed_is_lost_after_a_restart() {
        let events = [
            acp_session("session", Some("s-1")),
            acp_session("session", None),
        ];
        assert_eq!(
            acp_thread_in_log(events.iter(), "session", &later()),
            AcpLookup::Lost
        );
    }

    #[test]
    fn a_firing_rerun_after_keeping_its_session_finds_the_thread_lost() {
        let events = [
            acp_session_by(1, "session", Some("s-1")),
            acp_session_by(2, "session", Some("s-1")),
        ];
        assert_eq!(
            acp_thread_in_log(events.iter(), "session", &json!(2)),
            AcpLookup::Lost
        );
        assert_eq!(
            acp_thread_in_log(events.iter(), "session", &json!(3)),
            kept("s-1")
        );
    }

    #[test]
    fn a_firing_rerun_after_leaving_a_held_session_untouched_resumes_it() {
        let mut untouched = acp_session_by(2, "session", Some("s-1"));
        if let Event::StepProgressRecorded {
            ev: ir::StepEvent::Custom(value),
            ..
        } = &mut untouched
        {
            value["untouched"] = json!(true);
            value["held"] = json!(true);
        }
        let events = [acp_session_by(1, "session", Some("s-1")), untouched];
        let held = AcpLookup::Held(AcpThread {
            session: "s-1".into(),
            agent:   json!(["codex-acp"]).to_string(),
            cost:    None,
        });
        assert_eq!(acp_thread_in_log(events.iter(), "session", &json!(2)), held);
        assert_eq!(acp_thread_in_log(events.iter(), "session", &json!(3)), held);
        // A claim names the session untouched and says whether it is held;
        // an earlier version's untouched record, without `held`, was held.
        for (field, expected) in [
            (Some(false), kept("s-1")),
            (Some(true), held.clone()),
            (None, held.clone()),
        ] {
            let mut record = acp_session_by(2, "session", Some("s-1"));
            if let Event::StepProgressRecorded {
                ev: ir::StepEvent::Custom(value),
                ..
            } = &mut record
            {
                value["untouched"] = json!(true);
                if let Some(field) = field {
                    value["held"] = json!(field);
                }
            }
            assert_eq!(
                acp_thread_in_log([record].iter(), "session", &json!(2)),
                expected,
                "{field:?}"
            );
        }
    }

    #[test]
    fn concurrent_takers_of_an_acp_thread_never_both_get_its_session() {
        let sessions = SessionService::new();
        let session = AcpThread {
            session: "s-1".into(),
            agent:   json!(["codex-acp"]).to_string(),
            cost:    None,
        };
        for round in 0..200 {
            if round % 2 == 0 {
                sessions.retain_acp("t", session.clone());
            } else {
                sessions.retain_held_acp("t", session.clone());
            }
            let start = Barrier::new(8);
            let taken: Vec<AcpLookup> = thread::scope(|scope| {
                let takers: Vec<_> = (0..8)
                    .map(|_| {
                        scope.spawn(|| {
                            start.wait();
                            sessions.take_acp("t", || AcpLookup::Unused)
                        })
                    })
                    .collect();
                takers
                    .into_iter()
                    .map(|taker| taker.join().expect("the taker finishes"))
                    .collect()
            });
            let resumed = taken
                .iter()
                .filter(|found| matches!(found, AcpLookup::Kept(_) | AcpLookup::Held(_)))
                .count();
            assert_eq!(resumed, 1, "round {round}: {taken:?}");
            assert!(
                taken.iter().all(|found| matches!(
                    found,
                    AcpLookup::Kept(_) | AcpLookup::Held(_) | AcpLookup::Lost
                )),
                "round {round}: {taken:?}"
            );
        }
        // A held session kept while others take the thread is never taken
        // without its held mark.
        for round in 0..200 {
            sessions.mark_lost("t");
            let start = Barrier::new(5);
            let taken: Vec<AcpLookup> = thread::scope(|scope| {
                scope.spawn(|| {
                    start.wait();
                    sessions.retain_held_acp("t", session.clone());
                });
                let takers: Vec<_> = (0..4)
                    .map(|_| {
                        scope.spawn(|| {
                            start.wait();
                            sessions.take_acp("t", || AcpLookup::Unused)
                        })
                    })
                    .collect();
                takers
                    .into_iter()
                    .map(|taker| taker.join().expect("the taker finishes"))
                    .collect()
            });
            assert!(
                taken
                    .iter()
                    .all(|found| !matches!(found, AcpLookup::Kept(_))),
                "round {round}: {taken:?}"
            );
        }
        // A node that failed before taking the thread loses it unless it
        // holds a held session; one kept held meanwhile is never lost on a
        // stale reading.
        let agent = session.agent.clone();
        for round in 0..200 {
            sessions.mark_lost("t");
            let start = Barrier::new(5);
            thread::scope(|scope| {
                scope.spawn(|| {
                    start.wait();
                    sessions.retain_held_acp("t", session.clone());
                });
                for _ in 0..4 {
                    scope.spawn(|| {
                        start.wait();
                        sessions.lose_acp(
                            "t",
                            |found| held_for(found, Some(&agent)),
                            || AcpLookup::Unused,
                        )
                    });
                }
            });
            assert_eq!(sessions.acp("t"), Some(session.clone()), "round {round}");
            assert!(sessions.held("t"), "round {round}");
        }
        // A thread the sessions have no record of is taken from the log
        // once; a later taker finds it lost.
        let fresh = SessionService::new();
        assert_eq!(
            fresh.take_acp("u", || AcpLookup::Kept(session.clone())),
            AcpLookup::Kept(session.clone())
        );
        assert_eq!(
            fresh.take_acp("u", || AcpLookup::Kept(session.clone())),
            AcpLookup::Lost
        );
    }

    #[test]
    fn losing_an_acp_thread_spares_a_held_session_and_says_what_it_lost() {
        let sessions = SessionService::new();
        let kept = AcpThread {
            session: "s-1".into(),
            agent:   json!(["codex-acp"]).to_string(),
            cost:    None,
        };
        let other = Some(r#"["other"]"#);
        // A thread already lost: lost again, with nothing new to record.
        sessions.mark_lost("t");
        assert_eq!(
            sessions.lose_acp("t", |_| false, || AcpLookup::Unused),
            Some(false)
        );
        // A held session another node kept: a node that took the thread
        // first spares it whatever agent it runs; one that had not taken it
        // spares it only for the same agent.
        sessions.retain_held_acp("t", kept.clone());
        assert_eq!(
            sessions.lose_acp("t", |found| held_for(found, None), || AcpLookup::Unused),
            None
        );
        assert!(sessions.held("t"));
        assert_eq!(
            sessions.lose_acp("t", |found| held_for(found, other), || AcpLookup::Unused),
            Some(true)
        );
        assert_eq!(sessions.acp("t"), None);
        // A kept session is not spared, and its loss is new.
        sessions.retain_acp("t", kept);
        assert_eq!(
            sessions.lose_acp("t", |found| held_for(found, None), || AcpLookup::Unused),
            Some(true)
        );
        assert!(sessions.lost("t"));
    }

    #[test]
    fn a_native_conversation_after_the_acp_session_loses_it_after_a_restart() {
        let events = [acp_session("session", Some("s-1")), native("session")];
        assert_eq!(
            acp_thread_in_log(events.iter(), "session", &later()),
            AcpLookup::Lost
        );
        let events = [native("session")];
        assert_eq!(
            acp_thread_in_log(events.iter(), "session", &later()),
            AcpLookup::Lost
        );
        let events = [native("session"), acp_session("session", Some("s-1"))];
        assert_eq!(
            acp_thread_in_log(events.iter(), "session", &later()),
            kept("s-1")
        );
    }

    #[test]
    fn an_acp_conversation_is_one_a_restarted_native_node_cannot_continue() {
        let events = [acp_session("session", Some("s-1"))];
        assert!(had_conversation_in_log(events.iter(), "session"));
        assert!(!had_conversation_in_log(events.iter(), "other"));
    }

    #[test]
    fn an_agent_not_named_as_an_array_is_not_resumed() {
        let events = [progress(json!({
            "kind": ACP_SESSION_EVENT,
            "firing": 1,
            "thread": "session",
            "agent": "codex-acp",
            "session": "s-1",
        }))];
        assert_eq!(
            acp_thread_in_log(events.iter(), "session", &later()),
            AcpLookup::Lost
        );
    }

    #[test]
    fn a_failed_node_forgets_the_acp_session_and_a_later_success_keeps_one() {
        let sessions = SessionService::new();
        let first = AcpThread {
            session: "s-1".into(),
            agent:   "codex-acp".into(),
            cost:    None,
        };
        sessions.retain_acp("t", first.clone());
        assert_eq!(sessions.acp("t"), Some(first));
        sessions.mark_lost("t");
        assert_eq!(sessions.acp("t"), None);
        assert!(sessions.lost("t"));
        let second = AcpThread {
            session: "s-2".into(),
            agent:   "codex-acp".into(),
            cost:    None,
        };
        sessions.retain_acp("t", second.clone());
        assert_eq!(sessions.acp("t"), Some(second));
    }

    /// A held session stays held until a node opens it or the thread is
    /// lost.
    #[test]
    fn a_held_session_stays_held_until_the_thread_moves_on() {
        let sessions = SessionService::new();
        let held = AcpThread {
            session: "s-1".into(),
            agent:   "codex-acp".into(),
            cost:    None,
        };
        sessions.retain_held_acp("t", held.clone());
        assert_eq!(sessions.acp("t"), Some(held.clone()));
        assert!(sessions.held("t"));
        sessions.retain_acp("t", held.clone());
        assert!(!sessions.held("t"), "a node opened it");
        sessions.retain_held_acp("t", held);
        sessions.mark_lost("t");
        assert!(!sessions.held("t"), "the thread was lost");
    }

    /// A native node finds nothing of its own to continue once an ACP node
    /// used the thread, even after a native node on it failed.
    #[test]
    fn an_acp_success_leaves_a_native_node_nothing_to_continue() {
        let sessions = SessionService::new();
        sessions.mark_lost("t");
        sessions.retain_acp("t", AcpThread {
            session: "s-1".into(),
            agent:   "codex-acp".into(),
            cost:    None,
        });
        assert!(sessions.take("t").is_none());
        assert!(sessions.lost("t"), "a native node degrades");
        assert!(!sessions.lost("unused"));
    }
}
