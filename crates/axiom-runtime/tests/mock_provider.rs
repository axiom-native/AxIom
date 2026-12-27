//! Mock provider integration: text streaming, tool round-trip, and structured
//! provider-error propagation into `turn.failed` (status/network/retry_after_ms).

mod support;

use std::sync::Arc;
use std::time::Duration;

use axiom_core::event::EventKind;
use axiom_core::model::ToolOutput;
use axiom_core::{Tool, ToolContext, ToolSpec, TurnInput};
use axiom_providers::{MockProvider, MockScript};
use support::*;

use axiom_core::config::RuntimeConfig;

fn mock_runtime(scripts: Vec<MockScript>) -> axiom_runtime::Runtime {
    let runtime = runtime_with(turn_config());
    runtime
        .register_provider(Arc::new(MockProvider::new("mock", scripts)))
        .unwrap();
    runtime
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn text_script_streams_split_deltas_and_completes() {
    let runtime = mock_runtime(vec![MockScript::Text {
        reply: "one two three".into(),
        split: 3,
        delay_ms: 0,
    }]);
    let mut prof = profile("mock", "m");
    prof.tools = Some(Vec::new());
    let sid = runtime.create_session(session_config(prof)).unwrap();
    let session = runtime.session(sid).unwrap();
    let mut pump = Pump::new(session.subscribe(0).unwrap());
    session
        .submit(TurnInput {
            text: "go".into(),
            images: Vec::new(),
        })
        .unwrap();

    let mut deltas = Vec::new();
    let mut terminal = None;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        assert!(
            deadline.saturating_duration_since(tokio::time::Instant::now()) > Duration::ZERO,
            "timeout waiting for turn completion"
        );
        let event = pump
            .next(deadline.saturating_duration_since(tokio::time::Instant::now()))
            .await;
        match &event.kind {
            EventKind::TextDelta(d) => deltas.push(d.delta.clone()),
            EventKind::TurnCompleted(data) => {
                terminal = Some(data.clone());
                break;
            }
            EventKind::TurnFailed(_) | EventKind::TurnCancelled(_) => {
                panic!("unexpected terminal event")
            }
            _ => {}
        }
    }
    let data = terminal.expect("turn completed");
    assert_eq!(deltas.len(), 3, "expected exactly 3 text deltas");
    assert_eq!(deltas.concat(), "one two three");
    assert_eq!(data.final_message.text(), "one two three");
    assert_eq!(data.usage.input_tokens, 10);
    assert_eq!(data.usage.output_tokens, 5);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tool_script_round_trips_rust_tool_then_completes() {
    struct EchoTool;
    #[async_trait::async_trait]
    impl Tool for EchoTool {
        fn spec(&self) -> ToolSpec {
            serde_json::from_value(serde_json::json!({
                "name": "echo",
                "description": "echo",
                "parameters": {"type": "object", "properties": {"text": {"type": "string"}}}
            }))
            .unwrap()
        }
        async fn call(
            &self,
            args: serde_json::Value,
            _ctx: ToolContext,
        ) -> std::result::Result<ToolOutput, axiom_core::AxiomError> {
            Ok(ToolOutput::success(args))
        }
    }

    let runtime = mock_runtime(vec![
        MockScript::ToolCall {
            tool: "echo".into(),
            arguments_json: "{\"text\":\"AxIom\"}".into(),
        },
        MockScript::Text {
            reply: "done".into(),
            split: 1,
            delay_ms: 0,
        },
    ]);
    runtime.register_tool(Arc::new(EchoTool)).unwrap();
    let mut prof = profile("mock", "m");
    prof.tools = Some(vec!["echo".into()]);
    let sid = runtime.create_session(session_config(prof)).unwrap();
    let session = runtime.session(sid).unwrap();
    let mut pump = Pump::new(session.subscribe(0).unwrap());
    session
        .submit(TurnInput {
            text: "go".into(),
            images: Vec::new(),
        })
        .unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut saw_tool_completed = false;
    let mut final_text = None;
    loop {
        assert!(
            deadline.duration_since(tokio::time::Instant::now()) > Duration::ZERO,
            "timeout waiting for turn completion"
        );
        let event = pump.next(deadline.saturating_duration_since(tokio::time::Instant::now())).await;
        match &event.kind {
            EventKind::ToolCompleted(_) => saw_tool_completed = true,
            EventKind::TurnCompleted(data) => {
                final_text = Some(data.final_message.text());
                break;
            }
            EventKind::TurnFailed(_) | EventKind::TurnCancelled(_) => {
                panic!("unexpected terminal event")
            }
            _ => {}
        }
    }
    assert!(saw_tool_completed, "tool phase did not complete");
    assert_eq!(final_text.unwrap(), "done");
    // Committed history ends with the tool result and the final assistant text.
    let history = session.export_messages();
    let tool_msg = history
        .iter()
        .find(|m| matches!(m.role, axiom_core::Role::Tool))
        .expect("tool result message committed");
    assert!(tool_msg.text().contains("AxIom"), "tool result text committed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fail_script_propagates_status_and_retry_events() {
    // 429 with retry_after_ms is retryable: default RetryConfig retries 3 times,
    // emitting provider.retry each time, then fails the turn with the structured
    // error fields intact. Backoff is minimized to keep the test fast.
    let mut cfg = RuntimeConfig::default();
    cfg.retry.base_delay_ms = 1;
    cfg.retry.max_delay_ms = 2;
    let runtime = runtime_with(cfg);
    // One failure per attempt: the initial request plus all 3 retries must fail,
    // otherwise the queue drains and the mock would answer "mock exhausted"
    // as a successful turn.
    let fail = || {
        MockScript::Fail(
            axiom_core::ProviderError::http(429, "rate limited").with_retry_after_ms(Some(120)),
        )
    };
    runtime
        .register_provider(Arc::new(MockProvider::new(
            "mock",
            vec![fail(), fail(), fail(), fail()],
        )))
        .unwrap();

    let mut prof = profile("mock", "m");
    prof.tools = Some(Vec::new());
    let sid = runtime.create_session(session_config(prof)).unwrap();
    let session = runtime.session(sid).unwrap();
    let mut pump = Pump::new(session.subscribe(0).unwrap());
    session
        .submit(TurnInput {
            text: "go".into(),
            images: Vec::new(),
        })
        .unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let mut retries = 0usize;
    let mut failed = None;
    loop {
        assert!(
            deadline.saturating_duration_since(tokio::time::Instant::now()) > Duration::ZERO,
            "timeout waiting for turn.failed"
        );
        let event = pump
            .next(deadline.saturating_duration_since(tokio::time::Instant::now()))
            .await;
        match &event.kind {
            EventKind::ProviderRetry(_) => retries += 1,
            EventKind::TurnFailed(data) => {
                failed = Some(data.error.clone());
                break;
            }
            EventKind::TurnCompleted(_) | EventKind::TurnCancelled(_) => {
                panic!("unexpected terminal event")
            }
            _ => {}
        }
    }
    let error = failed.expect("turn failed");
    assert_eq!(retries, 3, "expected exactly 3 provider.retry events");
    assert_eq!(error.code.as_str(), "provider_error");
    assert_eq!(error.status, Some(429));
    assert_eq!(error.retry_after_ms, Some(120));
    assert_eq!(error.network, None);
}
