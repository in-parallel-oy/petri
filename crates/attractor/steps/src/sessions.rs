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
use std::sync::{Mutex, PoisonError};

use pebble_coding_agent::CodingAgentExport;
use runtime::driver::ResumeInfo;
use runtime::engine::Event;
use steps::StepCtx;

use crate::agent::{ACP_SESSION_EVENT, THREAD_EVENT};
use crate::fallback::Plan;

/// A resume loses the in-memory exports, including threads used by stages
/// that already finished. Their thread events survive in the execution log.
pub(crate) fn lost_on_resume(ctx: &StepCtx, thread: &str) -> bool {
    ctx.capability::<ResumeInfo>().is_some_and(|resume| {
        resume.log.events().any(|event| {
            matches!(event, Event::StepProgressRecorded {
                ev: ir::StepEvent::Custom(value), ..
            } if value["kind"] == THREAD_EVENT
                && value["backend"] == "api"
                && value["thread"].as_str() == Some(thread)
                && (value["fidelity"] == "full" || value["fidelity_source"] == "resume"))
        })
    })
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
}

/// What a thread holds for an ACP node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AcpLookup {
    /// A conversation to resume.
    Kept(AcpThread),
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
    if let Some(sessions) = sessions {
        if let Some(kept) = sessions.acp(thread) {
            return AcpLookup::Kept(kept);
        }
        if sessions.lost(thread) {
            return AcpLookup::Lost;
        }
    }
    ctx.capability::<ResumeInfo>()
        .map_or(AcpLookup::Unused, |resume| {
            acp_thread_in_log(resume.log.events(), thread)
        })
}

/// The last [`ACP_SESSION_EVENT`] for `thread` among `events`: a session
/// with its agent is a conversation to resume, a `null` session one the
/// thread lost.
fn acp_thread_in_log<'a>(events: impl Iterator<Item = &'a Event>, thread: &str) -> AcpLookup {
    events
        .filter_map(|event| match event {
            Event::StepProgressRecorded {
                ev: ir::StepEvent::Custom(value),
                ..
            } if value["kind"] == ACP_SESSION_EVENT && value["thread"].as_str() == Some(thread) => {
                Some(value)
            }
            _ => None,
        })
        .last()
        .map_or(AcpLookup::Unused, |value| {
            match (value["session"].as_str(), value["agent"].as_str()) {
                (Some(session), Some(agent)) => AcpLookup::Kept(AcpThread {
                    session: session.to_owned(),
                    agent:   agent.to_owned(),
                }),
                _ => AcpLookup::Lost,
            }
        })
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
}

impl SessionService {
    pub fn new() -> Self {
        Self::default()
    }

    /// Take the thread's retained session. The caller owns it until it
    /// puts it back with [`SessionService::retain`]; a caller that fails
    /// simply does not, which disposes of it.
    pub fn take(&self, thread: &str) -> Option<Retained> {
        self.retained
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(thread)
    }

    /// Keep the session for the next node on this thread.
    pub fn retain(&self, thread: &str, retained: Retained) {
        self.retained
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(thread.to_owned(), retained);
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

    /// Keep the ACP conversation for the next node on this thread.
    pub fn retain_acp(&self, thread: &str, kept: AcpThread) {
        self.acp
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(thread.to_owned(), kept);
        self.lost
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(thread);
    }

    /// The thread's conversation was discarded (the node failed or was
    /// cancelled).
    pub fn mark_lost(&self, thread: &str) {
        self.acp
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(thread);
        self.lost
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(thread.to_owned());
    }

    /// Whether the thread had a conversation that is gone.
    pub fn lost(&self, thread: &str) -> bool {
        self.lost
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
    use ir::FiringId;
    use serde_json::json;

    use super::*;

    fn progress(value: ir::Value) -> Event {
        Event::StepProgressRecorded {
            firing: FiringId::new(1),
            ev:     ir::StepEvent::Custom(value),
        }
    }

    fn acp_session(thread: &str, session: Option<&str>) -> Event {
        progress(json!({
            "kind": ACP_SESSION_EVENT,
            "node": "work",
            "firing": 1,
            "attempt": 1,
            "thread": thread,
            "agent": "codex-acp",
            "session": session,
        }))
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
            acp_thread_in_log(events.iter(), "session"),
            AcpLookup::Kept(AcpThread {
                session: "s-2".into(),
                agent:   "codex-acp".into(),
            })
        );
        assert_eq!(
            acp_thread_in_log(events.iter(), "unused"),
            AcpLookup::Unused
        );
    }

    #[test]
    fn a_thread_whose_last_acp_node_failed_is_lost_after_a_restart() {
        let events = [
            acp_session("session", Some("s-1")),
            acp_session("session", None),
        ];
        assert_eq!(acp_thread_in_log(events.iter(), "session"), AcpLookup::Lost);
    }

    #[test]
    fn a_failed_node_forgets_the_acp_session_and_a_later_success_keeps_one() {
        let sessions = SessionService::new();
        let kept = AcpThread {
            session: "s-1".into(),
            agent:   "codex-acp".into(),
        };
        sessions.retain_acp("t", kept.clone());
        assert_eq!(sessions.acp("t"), Some(kept));
        sessions.mark_lost("t");
        assert_eq!(sessions.acp("t"), None);
        assert!(sessions.lost("t"));
        sessions.retain_acp("t", AcpThread {
            session: "s-2".into(),
            agent:   "codex-acp".into(),
        });
        assert!(!sessions.lost("t"));
    }
}
