//! Tests for the Rust controlled-session wrapper: outcomes, approvals, child pumps, close.

mod support;

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axiom_core::event::EventKind;
use axiom_core::{ErrorCode, Event, Result, ToolOutput, ToolSpec, TurnId, TurnInput, Usage};
use axiom_runtime::host::{ActionRisk, ApprovalDecision, ApprovalRequest};
use axiom_runtime::{ControlOptions, EventStream, Session, TurnOutcome};
use support::*;

/// Subscribes to a session after a wrapper close, retrying only the transient
/// consumer-conflict while the aborted pump releases the cursor. Bounded by a watchdog.
async fn subscribe_after_close(session: &Session, timeout: Duration) -> EventStream {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        match session.subscribe(0) {
            Ok(stream) => return stream,
            Err(e)
                if e.code == ErrorCode::InvalidState
                    && e.message == "session already has a consumer" =>
            {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "timed out waiting for the aborted pump to release the session consumer"
                );
                tokio::task::yield_now().await;
            }
            Err(e) => panic!("unexpected error subscribing after close: {e:?}"),
        }
    }
}

/// Collects events until a terminal turn event, failing on timeout.
async fn drain_turn(pump: &mut Pump, timeout: Duration) -> Vec<Arc<Event>> {
    let deadline = tokio::time::Instant::now() + timeout;
    let mut events = Vec::new();
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(
            !remaining.is_zero(),
            "timed out waiting for turn terminal; seen={events:?}"
        );
        let event = pump.next(remaining).await;
        let terminal = matches!(
            event.kind,
            EventKind::TurnCompleted(_) | EventKind::TurnFailed(_) | EventKind::TurnCancelled(_)
        );
        events.push(event);
        if terminal {
            return events;
        }
    }
}

fn tool_history_texts(messages: &[axiom_core::Message]) -> Vec<String> {
    messages
        .iter()
        .filter(|m| m.role == axiom_core::Role::Tool)
        .map(|m| {
            m.content
                .iter()
                .filter_map(|p| match p {
                    axiom_core::ContentPart::Text { text } => Some(text.clone()),
                    _ => None,
                })
                .collect::<String>()
        })
        .collect()
}

/// Approval handler that records requests and answers from a fixed decision list.
struct RecordingApprover {
    decisions: Mutex<Vec<ApprovalDecision>>,
    calls: AtomicUsize,
}

impl RecordingApprover {
    fn always(decision: ApprovalDecision) -> Arc<Self> {
        Arc::new(Self {
            decisions: Mutex::new(vec![decision]),
            calls: AtomicUsize::new(0),
        })
    }
}

#[async_trait]
impl axiom_runtime::host::ApprovalHandler for RecordingApprover {
    async fn approve(&self, _request: ApprovalRequest) -> Result<ApprovalDecision> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let mut decisions = self.decisions.lock().unwrap();
        if decisions.len() > 1 {
            Ok(decisions.remove(0))
        } else {
            Ok(decisions[0].clone())
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn run_returns_completed_outcome() {
    let provider = ScriptedProvider::new("p");
    let runtime = runtime_with(turn_config());
    runtime.register_provider(provider.clone()).unwrap();
    let mut prof = profile("p", "m");
    prof.tools = Some(vec!["echo".into()]);
    let config = session_config(prof);
    let options = ControlOptions::default();
    let controlled = runtime.controlled_session(config, options).unwrap();
    provider.push(text_items("hi", 3, 2));
    let outcome = controlled
        .run(TurnInput {
            text: "go".into(),
            images: Vec::new(),
        })
        .await
        .unwrap();
    match outcome {
        TurnOutcome::Completed {
            reason,
            final_message,
            usage,
        } => {
            assert_eq!(reason, axiom_core::event::TurnCompletedReason::Complete);
            assert_eq!(final_message.text(), "hi");
            assert_eq!(
                usage,
                Usage {
                    input_tokens: 3,
                    output_tokens: 2
                }
            );
        }
        other => panic!("expected Completed, got {other:?}"),
    }
    controlled.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn listeners_see_events_and_close_settles_pending_run() {
    let provider = ScriptedProvider::new("p");
    let runtime = runtime_with(turn_config());
    runtime.register_provider(provider.clone()).unwrap();
    let mut prof = profile("p", "m");
    prof.tools = Some(vec!["echo".into()]);
    let gate = Gate::default();
    let controlled = runtime
        .controlled_session(session_config(prof), ControlOptions::default())
        .unwrap();
    let seen = Arc::new(AtomicUsize::new(0));
    let seen_clone = Arc::clone(&seen);
    controlled.on_event(move |_event| {
        seen_clone.fetch_add(1, Ordering::SeqCst);
    });
    provider.push_gated(gate.clone(), text_items("done", 1, 1));
    let run_handle = tokio::spawn({
        let controlled = controlled.clone();
        async move {
            controlled
                .run(TurnInput {
                    text: "go".into(),
                    images: Vec::new(),
                })
                .await
        }
    });
    // Wait until the turn started so close cancels an active turn (not a queued one).
    tokio::time::sleep(Duration::from_millis(50)).await;
    controlled.close().await.unwrap();
    let outcome = run_handle.await.unwrap().unwrap();
    assert!(matches!(outcome, TurnOutcome::Cancelled));
    // Wrapper closed: further runs are rejected, and listeners saw turn lifecycle events.
    assert!(matches!(
        controlled
            .run(TurnInput {
                text: "again".into(),
                images: Vec::new(),
            })
            .await,
        Err(e) if e.code == ErrorCode::InvalidState
    ));
    assert!(seen.load(Ordering::SeqCst) > 0);
    gate.release();
    runtime.shutdown().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn handler_denies_write_and_allows_explicitly() {
    let provider = ScriptedProvider::new("p");
    let runtime = runtime_with(turn_config());
    runtime.register_provider(provider.clone()).unwrap();

    let approver = RecordingApprover::always(ApprovalDecision::Deny);
    provider.push(tool_items(
        "call_w",
        "write_tool",
        &serde_json::json!({}),
        1,
        1,
    ));
    provider.push(text_items("done", 1, 1));

    let mut prof = profile("p", "m");
    prof.tools = Some(vec!["write_tool".into()]);
    let options = ControlOptions {
        auto_allow: vec![], // everything must go through the handler
        approval: Some(approver.clone()),
    };
    let controlled = runtime
        .controlled_session(session_config(prof), options)
        .unwrap();
    let write_spec = ToolSpec {
        name: "write_tool".into(),
        description: "Write".into(),
        parameters: serde_json::json!({"type": "object", "properties": {}}),
    };
    let write_tool = SimpleTool::new(write_spec, ToolOutput::success("written"));
    controlled
        .register_rust_action(write_tool.clone(), "Write", ActionRisk::Write)
        .unwrap();

    let outcome = controlled
        .run(TurnInput {
            text: "go".into(),
            images: Vec::new(),
        })
        .await
        .unwrap();
    assert!(matches!(outcome, TurnOutcome::Completed { .. }));
    assert_eq!(approver.calls.load(Ordering::SeqCst), 1);
    assert_eq!(write_tool.calls.lock().unwrap().len(), 0);
    controlled.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn subagent_child_stream_auto_pumps_to_listeners() {
    struct RuleProvider {
        id: String,
    }

    #[async_trait]
    impl axiom_core::Provider for RuleProvider {
        fn id(&self) -> &str {
            &self.id
        }

        async fn stream_chat(
            &self,
            req: axiom_core::ChatRequest,
            _cancel: tokio_util::sync::CancellationToken,
        ) -> std::result::Result<axiom_core::ChunkStream, axiom_core::ProviderError> {
            // Parent request spawns a sub-agent; child and post-tool requests finish.
            let items = if req
                .messages
                .iter()
                .any(|m| m.role == axiom_core::Role::Tool)
            {
                text_items("done", 1, 1)
            } else {
                tool_items(
                    "call_1",
                    "axiom_spawn_subagent",
                    &serde_json::json!({"task": "work"}),
                    2,
                    1,
                )
            };
            Ok(items_stream(items))
        }
    }

    let provider = Arc::new(RuleProvider { id: "p".into() });
    let runtime = runtime_with(turn_config());
    runtime.register_provider(provider).unwrap();
    let mut prof = profile("p", "m");
    prof.tools = Some(vec!["axiom_spawn_subagent".into()]);
    let controlled = runtime
        .controlled_session(session_config(prof), ControlOptions::default())
        .unwrap();

    let child_deltas = Arc::new(Mutex::new(Vec::<(u64, String)>::new()));
    let root_id = controlled.id();
    let sink = Arc::clone(&child_deltas);
    controlled.on_event(move |event| {
        if let EventKind::TextDelta(data) = &event.kind {
            if event.session_id.get() != root_id.get() {
                sink.lock()
                    .unwrap()
                    .push((event.session_id.get(), data.delta.clone()));
            }
        }
    });

    let outcome = controlled
        .run(TurnInput {
            text: "spawn".into(),
            images: Vec::new(),
        })
        .await
        .unwrap();
    assert!(matches!(outcome, TurnOutcome::Completed { .. }));

    // The child turn ("work" input) produces its own assistant text via the rule
    // provider's post-tool branch... the child's own turn: first child request has no
    // tool message, so it spawns again? No: depth limit. Use the child's final text.
    let deltas = child_deltas.lock().unwrap().clone();
    assert!(
        !deltas.is_empty(),
        "expected auto-pumped child stream deltas, got none"
    );
    assert!(deltas.iter().all(|(sid, _)| *sid != root_id.get()));
    controlled.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auto_allow_read_bypasses_handler_and_write_denies_without_handler() {
    let provider = ScriptedProvider::new("p");
    let runtime = runtime_with(turn_config());
    runtime.register_provider(provider.clone()).unwrap();

    // Script: request the gated read tool, then the gated write tool, then finish.
    provider.push(tool_items(
        "call_r",
        "read_tool",
        &serde_json::json!({}),
        1,
        1,
    ));
    provider.push(tool_items(
        "call_w",
        "write_tool",
        &serde_json::json!({}),
        1,
        1,
    ));
    provider.push(text_items("done", 1, 1));

    let mut prof = profile("p", "m");
    prof.tools = Some(vec!["read_tool".into(), "write_tool".into()]);
    let options = ControlOptions::default(); // auto_allow = [Read], no handler
    let controlled = runtime
        .controlled_session(session_config(prof), options)
        .unwrap();

    let read_spec = ToolSpec {
        name: "read_tool".into(),
        description: "Read".into(),
        parameters: serde_json::json!({"type": "object", "properties": {}}),
    };
    let write_spec = ToolSpec {
        name: "write_tool".into(),
        description: "Write".into(),
        parameters: serde_json::json!({"type": "object", "properties": {}}),
    };
    let read_tool = SimpleTool::new(read_spec, ToolOutput::success("ok"));
    let write_tool = SimpleTool::new(write_spec, ToolOutput::success("written"));
    controlled
        .register_rust_action(read_tool.clone(), "Read", ActionRisk::Read)
        .unwrap();
    controlled
        .register_rust_action(write_tool.clone(), "Write", ActionRisk::Write)
        .unwrap();

    let outcome = controlled
        .run(TurnInput {
            text: "go".into(),
            images: Vec::new(),
        })
        .await
        .unwrap();
    // The turn completes: the read tool executed via auto-allow; the write tool was
    // denied (permission_denied output) but the turn continues, so the model still
    // finishes. The exact tool outputs are asserted via the committed history.
    assert!(matches!(outcome, TurnOutcome::Completed { .. }));
    let history = controlled.export_messages();
    let tool_texts: Vec<String> = history
        .iter()
        .filter(|m| m.role == axiom_core::Role::Tool)
        .map(|m| {
            m.content
                .iter()
                .filter_map(|p| match p {
                    axiom_core::ContentPart::Text { text } => Some(text.clone()),
                    _ => None,
                })
                .collect::<String>()
        })
        .collect();
    // Read action executed (auto-allow); write action denied with permission_denied and
    // its tool body never ran.
    assert_eq!(read_tool.calls.lock().unwrap().len(), 1);
    assert_eq!(write_tool.calls.lock().unwrap().len(), 0);
    assert_eq!(tool_texts.len(), 2);
    assert!(
        tool_texts[0].contains("ok"),
        "read output: {}",
        tool_texts[0]
    );
    assert!(
        tool_texts[1].contains("permission_denied"),
        "write output: {}",
        tool_texts[1]
    );
    controlled.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn empty_auto_allow_gates_read_actions() {
    let provider = ScriptedProvider::new("p");
    let runtime = runtime_with(turn_config());
    runtime.register_provider(provider.clone()).unwrap();

    provider.push(tool_items(
        "call_r",
        "read_tool",
        &serde_json::json!({}),
        1,
        1,
    ));
    provider.push(text_items("done", 1, 1));

    let mut prof = profile("p", "m");
    prof.tools = Some(vec!["read_tool".into()]);
    let approver = RecordingApprover::always(ApprovalDecision::Deny);
    let options = ControlOptions {
        auto_allow: vec![],
        approval: Some(approver.clone()),
    };
    let controlled = runtime
        .controlled_session(session_config(prof), options)
        .unwrap();
    let read_spec = ToolSpec {
        name: "read_tool".into(),
        description: "Read".into(),
        parameters: serde_json::json!({"type": "object", "properties": {}}),
    };
    let read_tool = SimpleTool::new(read_spec, ToolOutput::success("ok"));
    controlled
        .register_rust_action(read_tool.clone(), "Read", ActionRisk::Read)
        .unwrap();

    let outcome = controlled
        .run(TurnInput {
            text: "go".into(),
            images: Vec::new(),
        })
        .await
        .unwrap();
    assert!(matches!(outcome, TurnOutcome::Completed { .. }));
    assert_eq!(approver.calls.load(Ordering::SeqCst), 1);
    assert_eq!(read_tool.calls.lock().unwrap().len(), 0);
    let tool_texts = tool_history_texts(&controlled.export_messages());
    assert_eq!(tool_texts.len(), 1);
    assert!(
        tool_texts[0].contains("permission_denied"),
        "read output: {}",
        tool_texts[0]
    );
    assert!(
        tool_texts[0].contains("denied by user"),
        "read output: {}",
        tool_texts[0]
    );
    controlled.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn close_denies_default_read_action() {
    let provider = ScriptedProvider::new("p");
    let runtime = runtime_with(turn_config());
    runtime.register_provider(provider.clone()).unwrap();

    let mut prof = profile("p", "m");
    prof.tools = Some(vec!["read_tool".into()]);
    let controlled = runtime
        .controlled_session(session_config(prof), ControlOptions::default())
        .unwrap();
    let read_spec = ToolSpec {
        name: "read_tool".into(),
        description: "Read".into(),
        parameters: serde_json::json!({"type": "object", "properties": {}}),
    };
    let read_tool = SimpleTool::new(read_spec, ToolOutput::success("ok"));
    controlled
        .register_rust_action(read_tool.clone(), "Read", ActionRisk::Read)
        .unwrap();

    let session = controlled.session().clone();
    controlled.close().await.unwrap();

    let mut pump = Pump::new(subscribe_after_close(&session, Duration::from_secs(2)).await);
    provider.push(tool_items(
        "call_r",
        "read_tool",
        &serde_json::json!({}),
        1,
        1,
    ));
    provider.push(text_items("done", 1, 1));
    session
        .submit(TurnInput {
            text: "go".into(),
            images: Vec::new(),
        })
        .unwrap();
    let events = drain_turn(&mut pump, Duration::from_secs(2)).await;

    let completed = events
        .iter()
        .find_map(|e| match &e.kind {
            EventKind::ToolCompleted(data) => Some(data),
            _ => None,
        })
        .expect("tool.completed");
    assert!(completed.output.is_error);
    assert_eq!(
        completed.output.error.as_ref().unwrap().code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(read_tool.calls.lock().unwrap().len(), 0);
    assert!(events.iter().any(|e| matches!(
        &e.kind,
        EventKind::TurnCompleted(data) if data.final_message.text() == "done"
    )));
    let tool_texts = tool_history_texts(&session.export_messages());
    assert!(
        tool_texts.iter().any(|t| t.contains("permission_denied")),
        "tool history: {tool_texts:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn close_denies_rust_action_through_underlying_session() {
    let provider = ScriptedProvider::new("p");
    let runtime = runtime_with(turn_config());
    runtime.register_provider(provider.clone()).unwrap();

    let mut prof = profile("p", "m");
    prof.tools = Some(vec!["write_tool".into()]);
    let controlled = runtime
        .controlled_session(session_config(prof), ControlOptions::default())
        .unwrap();
    let write_spec = ToolSpec {
        name: "write_tool".into(),
        description: "Write".into(),
        parameters: serde_json::json!({"type": "object", "properties": {}}),
    };
    let write_tool = SimpleTool::new(write_spec, ToolOutput::success("written"));
    controlled
        .register_rust_action(write_tool.clone(), "Write", ActionRisk::Write)
        .unwrap();

    let session = controlled.session().clone();
    controlled.close().await.unwrap();

    let mut pump = Pump::new(subscribe_after_close(&session, Duration::from_secs(2)).await);
    provider.push(tool_items(
        "call_w",
        "write_tool",
        &serde_json::json!({}),
        1,
        1,
    ));
    provider.push(text_items("done", 1, 1));
    session
        .submit(TurnInput {
            text: "go".into(),
            images: Vec::new(),
        })
        .unwrap();
    let events = drain_turn(&mut pump, Duration::from_secs(2)).await;

    let completed = events
        .iter()
        .find_map(|e| match &e.kind {
            EventKind::ToolCompleted(data) => Some(data),
            _ => None,
        })
        .expect("tool.completed");
    assert!(completed.output.is_error);
    assert_eq!(
        completed.output.error.as_ref().unwrap().code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(write_tool.calls.lock().unwrap().len(), 0);
    assert!(events.iter().any(|e| matches!(
        &e.kind,
        EventKind::TurnCompleted(data) if data.final_message.text() == "done"
    )));
    let tool_texts = tool_history_texts(&session.export_messages());
    assert!(
        tool_texts.iter().any(|t| t.contains("permission_denied")),
        "tool history: {tool_texts:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn close_denies_host_action_before_invocation_request() {
    let provider = ScriptedProvider::new("p");
    let runtime = runtime_with(turn_config());
    runtime.register_provider(provider.clone()).unwrap();

    let mut prof = profile("p", "m");
    prof.tools = Some(vec!["host_write".into()]);
    let controlled = runtime
        .controlled_session(session_config(prof), ControlOptions::default())
        .unwrap();
    let spec = ToolSpec {
        name: "host_write".into(),
        description: "Host write".into(),
        parameters: serde_json::json!({"type": "object", "properties": {}}),
    };
    controlled
        .register_action(spec, "Host write", ActionRisk::Write)
        .unwrap();

    let session = controlled.session().clone();
    controlled.close().await.unwrap();

    let mut pump = Pump::new(subscribe_after_close(&session, Duration::from_secs(2)).await);
    provider.push(tool_items(
        "call_w",
        "host_write",
        &serde_json::json!({}),
        1,
        1,
    ));
    provider.push(text_items("done", 1, 1));
    session
        .submit(TurnInput {
            text: "go".into(),
            images: Vec::new(),
        })
        .unwrap();
    let events = drain_turn(&mut pump, Duration::from_secs(2)).await;

    let completed = events
        .iter()
        .find_map(|e| match &e.kind {
            EventKind::ToolCompleted(data) => Some(data),
            _ => None,
        })
        .expect("tool.completed");
    assert!(completed.output.is_error);
    assert_eq!(
        completed.output.error.as_ref().unwrap().code,
        ErrorCode::PermissionDenied
    );
    assert!(
        !events
            .iter()
            .any(|e| matches!(&e.kind, EventKind::ToolInvocationRequested(_))),
        "denied host action must not request host invocation"
    );
    assert!(events.iter().any(|e| matches!(
        &e.kind,
        EventKind::TurnCompleted(data) if data.final_message.text() == "done"
    )));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn foreign_action_routing_remains_unchanged() {
    let provider = ScriptedProvider::new("p");
    let runtime = runtime_with(turn_config());
    runtime.register_provider(provider.clone()).unwrap();

    let approver = RecordingApprover::always(ApprovalDecision::Allow);
    let controlled = runtime
        .controlled_session(
            session_config(profile("p", "m")),
            ControlOptions {
                auto_allow: vec![ActionRisk::Read],
                approval: Some(approver.clone()),
            },
        )
        .unwrap();

    let read_spec = ToolSpec {
        name: "read_tool".into(),
        description: "Read".into(),
        parameters: serde_json::json!({"type": "object", "properties": {}}),
    };
    let write_spec = ToolSpec {
        name: "write_tool".into(),
        description: "Write".into(),
        parameters: serde_json::json!({"type": "object", "properties": {}}),
    };
    let read_tool = SimpleTool::new(read_spec, ToolOutput::success("ok"));
    let write_tool = SimpleTool::new(write_spec, ToolOutput::success("written"));
    controlled
        .register_rust_action(read_tool.clone(), "Read", ActionRisk::Read)
        .unwrap();
    controlled
        .register_rust_action(write_tool.clone(), "Write", ActionRisk::Write)
        .unwrap();

    // Separate plain session, foreign to the controlled wrapper.
    let mut prof = profile("p", "m");
    prof.tools = Some(vec!["read_tool".into(), "write_tool".into()]);
    let sid = runtime.create_session(session_config(prof)).unwrap();
    let foreign = runtime.session(sid).unwrap();
    let mut pump = Pump::new(foreign.subscribe(0).unwrap());

    provider.push(tool_items(
        "call_r",
        "read_tool",
        &serde_json::json!({}),
        1,
        1,
    ));
    provider.push(tool_items(
        "call_w",
        "write_tool",
        &serde_json::json!({}),
        1,
        1,
    ));
    provider.push(text_items("done", 1, 1));
    foreign
        .submit(TurnInput {
            text: "go".into(),
            images: Vec::new(),
        })
        .unwrap();
    let events = drain_turn(&mut pump, Duration::from_secs(2)).await;

    let tool_texts = tool_history_texts(&foreign.export_messages());
    assert_eq!(tool_texts.len(), 2);
    assert!(
        tool_texts[0].contains("ok"),
        "foreign read output: {}",
        tool_texts[0]
    );
    assert!(
        tool_texts[1].contains("permission_denied"),
        "foreign write output: {}",
        tool_texts[1]
    );
    assert_eq!(read_tool.calls.lock().unwrap().len(), 1);
    assert_eq!(write_tool.calls.lock().unwrap().len(), 0);
    assert_eq!(approver.calls.load(Ordering::SeqCst), 0);
    assert!(
        events
            .iter()
            .any(|e| matches!(&e.kind, EventKind::TurnCompleted(_)))
    );
    controlled.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn run_close_admission_race_always_settles() {
    for iteration in 0..24 {
        let provider = ScriptedProvider::new("p");
        let runtime = runtime_with(turn_config());
        runtime.register_provider(provider.clone()).unwrap();
        let gate = Gate::default();
        provider.push_gated(gate.clone(), text_items("race", 1, 1));
        provider.push(text_items("probe", 1, 1));
        let controlled = runtime
            .controlled_session(session_config(fifo_profile("p")), ControlOptions::default())
            .unwrap();
        let run_handle = tokio::spawn({
            let controlled = controlled.clone();
            async move {
                controlled
                    .run(TurnInput {
                        text: "go".into(),
                        images: Vec::new(),
                    })
                    .await
            }
        });
        let close_handle = tokio::spawn({
            let controlled = controlled.clone();
            async move { controlled.close().await }
        });
        let (run_result, close_result) = tokio::time::timeout(Duration::from_secs(5), async {
            let close_result = close_handle.await.expect("close task");
            let run_result = run_handle.await.expect("run task");
            (run_result, close_result)
        })
        .await
        .unwrap_or_else(|_| panic!("iteration {iteration}: run/close timed out"));
        close_result.expect("close");
        match &run_result {
            Ok(TurnOutcome::Cancelled | TurnOutcome::Completed { .. }) => {}
            Ok(TurnOutcome::Failed { error }) => {
                panic!("iteration {iteration}: unexpected run failure {error:?}")
            }
            Err(err) => assert_eq!(
                err.code,
                ErrorCode::InvalidState,
                "iteration {iteration}: unexpected admission error {err:?}"
            ),
        }

        // Cleanup release only: cancellation must not depend on the provider gate.
        gate.release();
        let session = runtime.session(controlled.id()).unwrap();
        let stream = subscribe_after_close(&session, Duration::from_secs(5)).await;
        let mut pump = Pump::new(stream);
        let probe_id = session
            .submit(TurnInput {
                text: "probe".into(),
                images: Vec::new(),
            })
            .unwrap();

        // Native turn IDs are runtime-global and monotonic, so the probe's ID reveals
        // whether the racing run was admitted without relying on timing.
        let admitted = match probe_id.get() {
            1 => false,
            2 => true,
            id => panic!("iteration {iteration}: unexpected probe turn id {id}"),
        };
        if run_result.is_ok() {
            assert!(
                admitted,
                "iteration {iteration}: successful run must have admitted a native turn"
            );
        }
        let race_id = admitted.then(|| TurnId::new(1).unwrap());

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let mut terminals: HashMap<TurnId, usize> = HashMap::new();
        loop {
            let probe_done = terminals.get(&probe_id).copied() == Some(1);
            let race_done = race_id.is_none_or(|id| terminals.get(&id).copied() == Some(1));
            if probe_done && race_done {
                break;
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            assert!(
                !remaining.is_zero(),
                "iteration {iteration}: timed out draining native terminals; seen={terminals:?}"
            );
            let event = pump.next(remaining).await;
            if is_terminal(&event)
                && let Some(turn_id) = event.turn_id
            {
                *terminals.entry(turn_id).or_default() += 1;
            }
        }
        assert_eq!(terminals.get(&probe_id), Some(&1));
        if let Some(race_id) = race_id {
            assert_eq!(
                terminals.get(&race_id),
                Some(&1),
                "iteration {iteration}: admitted race turn must reach exactly one terminal"
            );
            assert_eq!(terminals.len(), 2);
        } else {
            assert_eq!(
                terminals.keys().copied().collect::<Vec<_>>(),
                vec![probe_id],
                "iteration {iteration}: rejected run must not leave a native turn"
            );
        }
        runtime.shutdown().unwrap();
    }
}
