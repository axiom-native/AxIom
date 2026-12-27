//! Development mock provider: static, offline scripted responses for host
//! integration smoke tests and binding tests.
//!
//! Not reachable through `ProviderConfig`/`build_provider` (frozen decision #8
//! keeps the config `kind` enum closed) — register it explicitly:
//!
//! ```rust,ignore
//! let mock = MockProvider::new("mock", vec![MockScript::Text {
//!     reply: "hello".into(), split: 3, delay_ms: 0,
//! }]);
//! runtime.register_provider(mock);
//! ```
//!
//! Production safety: it performs no I/O, never reads the request, and only ever
//! emits the scripted content, so it cannot leak host data; still treat it as a
//! test-only dependency of the binary it is registered into.

use std::collections::VecDeque;
use std::sync::Mutex;

use async_trait::async_trait;
use tokio_util::sync::CancellationToken;

use axiom_core::Provider;
use axiom_core::error::ProviderError;
use axiom_core::model::{ChunkStream, FinishReason, StreamChunk, Usage};

/// One scripted response per provider request; scripts are consumed in order.
#[derive(Debug, Clone)]
pub enum MockScript {
    /// Stream `reply` back as `split` `text_delta` chunks (single chunk when
    /// `split <= 1`), sleeping `delay_ms` between chunks (cancellation-aware).
    /// Ends with a fixed `Usage` (10/5) and `Finish(Stop)`.
    Text {
        reply: String,
        split: usize,
        delay_ms: u64,
    },
    /// One tool-call round: emits a single `tool_call_delta` (index 0,
    /// id `mock_call_1`) carrying `tool`/`arguments_json`, then `Usage` and
    /// `Finish(ToolCalls)`.
    ToolCall {
        tool: String,
        arguments_json: String,
    },
    /// Fail the request with the given structured provider error; fields
    /// (`status`/`network`/`retry_after_ms`) pass through unchanged so hosts can
    /// exercise the retry and error-propagation paths.
    Fail(ProviderError),
}

/// A [`Provider`] that replays a fixed queue of [`MockScript`]s, one per request.
///
/// When the queue runs dry, every further request answers with a single-delta
/// `Text` script replying `"mock exhausted"` so long loops fail visibly instead
/// of hanging or silently succeeding.
pub struct MockProvider {
    id: String,
    scripts: Mutex<VecDeque<MockScript>>,
}

impl MockProvider {
    /// Creates a mock provider serving `scripts` in order, one per request.
    pub fn new(id: impl Into<String>, scripts: Vec<MockScript>) -> Self {
        Self {
            id: id.into(),
            scripts: Mutex::new(scripts.into_iter().collect()),
        }
    }

    fn next_script(&self) -> MockScript {
        let mut guard = self.scripts.lock().unwrap_or_else(|e| e.into_inner());
        guard.pop_front().unwrap_or(MockScript::Text {
            reply: "mock exhausted".to_string(),
            split: 1,
            delay_ms: 0,
        })
    }
}

#[async_trait]
impl Provider for MockProvider {
    fn id(&self) -> &str {
        &self.id
    }

    async fn stream_chat(
        &self,
        _req: axiom_core::model::ChatRequest,
        cancel: CancellationToken,
    ) -> std::result::Result<ChunkStream, ProviderError> {
        let script = self.next_script();
        match script {
            MockScript::Fail(error) => Err(error),
            MockScript::ToolCall {
                tool,
                arguments_json,
            } => {
                let stream = async_stream::stream! {
                    yield Ok(StreamChunk::ToolCallDelta {
                        index: 0,
                        id: Some("mock_call_1".to_string()),
                        name: Some(tool),
                        arguments_delta: arguments_json,
                    });
                    yield Ok(StreamChunk::Usage { usage: Usage { input_tokens: 10, output_tokens: 5 } });
                    yield Ok(StreamChunk::Finish { reason: FinishReason::ToolCalls });
                };
                Ok(Box::pin(stream))
            }
            MockScript::Text {
                reply,
                split,
                delay_ms,
            } => {
                // Split the reply into `split` non-empty chunks; byte-rounded
                // boundaries are fine for a mock.
                let parts = split_chunks(&reply, split);
                let stream = async_stream::stream! {
                    for part in parts {
                        if cancel.is_cancelled() {
                            yield Err(ProviderError::new("cancelled"));
                            return;
                        }
                        if delay_ms > 0 {
                            let slept = tokio::select! {
                                biased;
                                _ = cancel.cancelled() => Err(()),
                                _ = tokio::time::sleep(std::time::Duration::from_millis(delay_ms)) => Ok(()),
                            };
                            if let Err(()) = slept {
                                yield Err(ProviderError::new("cancelled"));
                                return;
                            }
                        }
                        yield Ok(StreamChunk::TextDelta { delta: part });
                    }
                    yield Ok(StreamChunk::Usage { usage: Usage { input_tokens: 10, output_tokens: 5 } });
                    yield Ok(StreamChunk::Finish { reason: FinishReason::Stop });
                };
                Ok(Box::pin(stream))
            }
        }
    }
}

/// Splits `text` into at most `split` chunks of near-equal length (one chunk
/// when `split` is 0 or 1, or the text is empty).
fn split_chunks(text: &str, split: usize) -> Vec<String> {
    if split <= 1 || text.is_empty() {
        return vec![text.to_string()];
    }
    let len = text.len();
    let size = len.div_ceil(split);
    text.as_bytes()
        .chunks(size)
        .map(|b| String::from_utf8_lossy(b).into_owned())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_chunks_covers_single_and_multi() {
        assert_eq!(split_chunks("abc", 0), vec!["abc"]);
        assert_eq!(split_chunks("abc", 1), vec!["abc"]);
        assert_eq!(split_chunks("abcdef", 3), vec!["ab", "cd", "ef"]);
        assert_eq!(split_chunks("abcdef", 4), vec!["ab", "cd", "ef"]);
        assert_eq!(split_chunks("", 3), vec![""]);
    }
}
