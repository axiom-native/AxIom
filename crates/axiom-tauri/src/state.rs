//! Shared Tauri application state: runtime ownership, window/session ownership, subscriptions,
//! pending host-tool invocations, and window cleanup.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use axiom_core::event::{Event, EventKind};
use axiom_core::{
    AgentProfile, AxiomError, ErrorCode, HookConfig, HookId, HookRequestId, HookResponse,
    InvocationId, Message, Result, SessionConfig, SessionId, ToolOutput, TurnId, TurnInput,
};
use axiom_runtime::{EventStream, Runtime};
use serde_json::Value;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

struct Subscription {
    cancel: CancellationToken,
    join: JoinHandle<()>,
}

struct PendingInvocation {
    session_id: SessionId,
    window: String,
}

struct PendingHook {
    session_id: SessionId,
    window: String,
}

/// Observer invoked synchronously while the single consumer task forwards a batch.
pub type Observer = Arc<dyn Fn(&[Arc<Event>]) + Send + Sync>;

/// Event batch sink used by the Tauri `Channel` adapter (or test sinks).
pub type Sink = Arc<dyn Fn(Vec<Arc<Event>>) -> std::result::Result<(), ()> + Send + Sync>;

/// Creates the sink used for a child session's auto-subscription. Returning `None` skips
/// the subscription for that child (frozen decision #11: child events never mirror into the
/// parent stream; they go to a sink of the host's choosing).
pub type ChildSinkFactory = Arc<dyn Fn(&str, SessionId, SessionId) -> Option<Sink> + Send + Sync>;

/// One-shot waiter for the outcome of a turn submitted through `axiom_run`.
struct RunWaiter {
    tx: oneshot::Sender<Value>,
}

/// Work collected under the state lock that the pump must run outside it.
enum AutoAction {
    /// Answer an approval `hook.request` on behalf of the host.
    RespondApproval {
        request_id: HookRequestId,
        window: String,
        response: HookResponse,
    },
    /// Forward an approval `hook.request` to the window's approval sink.
    ForwardApproval { sink: Sink, batch: Vec<Arc<Event>> },
    /// Auto-subscribe a child session stream with the factory-produced sink.
    SubscribeChild { child: SessionId, sink: Sink },
}

struct ApprovalHookState {
    hook_id: HookId,
    /// Per-window policy and approval sink; a missing window entry fails closed.
    windows: HashMap<String, ApprovalWindowState>,
}

struct ApprovalWindowState {
    auto_allow: Vec<String>,
    sink: Option<Sink>,
}

#[derive(Default)]
struct StateInner {
    owners: HashMap<SessionId, String>,
    pending: HashMap<InvocationId, PendingInvocation>,
    hook_owners: HashMap<HookId, String>,
    pending_hooks: HashMap<HookRequestId, PendingHook>,
    subscriptions: HashMap<SessionId, Subscription>,
    active_turns: HashMap<SessionId, HashSet<TurnId>>,
    observer: Option<Observer>,
    /// One waiter per in-flight `axiom_run` call.
    run_waiters: HashMap<TurnId, RunWaiter>,
    /// Turns submitted through `axiom_run` awaiting their terminal event,
    /// mapped to `(session_id, window)`.
    run_pending: HashMap<TurnId, (SessionId, String)>,
    approval: Option<ApprovalHookState>,
    /// Host actions registered through `axiom_register_action`, by name.
    actions: HashMap<String, String>,
    child_sink_factory: Option<ChildSinkFactory>,
    auto_subscribed: HashSet<SessionId>,
}

/// Shared Tauri application state. Cloneable cheaply; all maps live behind one short lock.
#[derive(Clone)]
pub struct AgentState {
    runtime: Runtime,
    inner: Arc<Mutex<StateInner>>,
    /// Serializes native turn admission with terminal observation and window cleanup.
    ///
    /// Lock order: `turn_admission` → `approval_init` (when needed) → `StateInner`.
    /// Never hold `turn_admission` or `StateInner` across an `.await`, a child-sink
    /// factory call, an event sink, or any other host callback.
    turn_admission: Arc<Mutex<()>>,
    /// Serializes approval hook registration/unregistration with its state mutations.
    approval_init: Arc<Mutex<()>>,
}

impl AgentState {
    /// Creates state backed by an already constructed runtime.
    pub fn new(runtime: Runtime) -> Self {
        Self {
            runtime,
            inner: Arc::new(Mutex::new(StateInner::default())),
            turn_admission: Arc::new(Mutex::new(())),
            approval_init: Arc::new(Mutex::new(())),
        }
    }

    /// Returns the wrapped runtime (used by host setup code for tool/provider registration).
    pub fn runtime(&self) -> &Runtime {
        &self.runtime
    }

    /// Installs an optional synchronous observer called while the single consumer task forwards a
    /// batch. The observer must not block; examples use it to asynchronously answer bridge requests
    /// without creating a second subscription.
    pub fn set_event_observer(&self, observer: Option<Observer>) {
        self.lock().observer = observer;
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, StateInner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn ensure_owner(&self, window: &str, session_id: SessionId) -> Result<()> {
        let inner = self.lock();
        match inner.owners.get(&session_id) {
            Some(owner) if owner == window => Ok(()),
            _ => Err(AxiomError::not_found("session not found for this window")),
        }
    }

    /// Creates a session owned by the given window label.
    pub fn create_for(&self, window: &str, config: SessionConfig) -> Result<SessionId> {
        let id = self.runtime.create_session(config)?;
        self.lock().owners.insert(id, window.to_owned());
        Ok(id)
    }

    /// Restores a session with a preserved ID and inline history, owned by the given window.
    pub fn restore_for(
        &self,
        window: &str,
        id: SessionId,
        profile: AgentProfile,
        messages: Vec<Message>,
    ) -> Result<SessionId> {
        let id = self.runtime.import_session(id, profile, messages)?;
        self.lock().owners.insert(id, window.to_owned());
        Ok(id)
    }

    /// Lists `{session_id, profile}` entries for sessions owned by the given window, sorted by ID.
    pub fn list_for(&self, window: &str) -> Vec<serde_json::Value> {
        let ids: Vec<SessionId> = {
            let inner = self.lock();
            let mut ids: Vec<SessionId> = inner
                .owners
                .iter()
                .filter(|(_, owner)| owner.as_str() == window)
                .map(|(id, _)| *id)
                .collect();
            ids.sort();
            ids
        };
        ids.into_iter()
            .filter_map(|id| {
                let profile = self.runtime.session(id).ok()?.profile();
                Some(serde_json::json!({
                    "session_id": id.get(),
                    "profile": profile,
                }))
            })
            .collect()
    }

    /// Submits a turn on a window-owned session.
    pub fn submit_for(
        &self,
        window: &str,
        session_id: SessionId,
        input: TurnInput,
    ) -> Result<TurnId> {
        let (turn_id, _) = self.submit_admitted(window, session_id, input, false)?;
        Ok(turn_id)
    }

    /// Submits a turn under `turn_admission`; when `register_waiter` is set, installs the
    /// `run_pending` entry and `RunWaiter` before releasing admission so a terminal event
    /// cannot be observed before the waiter exists.
    fn submit_admitted(
        &self,
        window: &str,
        session_id: SessionId,
        input: TurnInput,
        register_waiter: bool,
    ) -> Result<(TurnId, Option<oneshot::Receiver<Value>>)> {
        self.ensure_owner(window, session_id)?;
        let session = self.runtime.session(session_id)?;
        let admission = self
            .turn_admission
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        {
            let inner = self.lock();
            let owned = inner
                .owners
                .get(&session_id)
                .is_some_and(|owner| owner == window);
            if !owned {
                return Err(AxiomError::not_found("session not found for this window"));
            }
        }
        let turn_id = session.submit(input)?;
        let rx = {
            let mut inner = self.lock();
            inner
                .active_turns
                .entry(session_id)
                .or_default()
                .insert(turn_id);
            if register_waiter {
                let (tx, rx) = oneshot::channel();
                inner
                    .run_pending
                    .insert(turn_id, (session_id, window.to_owned()));
                inner.run_waiters.insert(turn_id, RunWaiter { tx });
                Some(rx)
            } else {
                None
            }
        };
        drop(admission);
        Ok((turn_id, rx))
    }

    /// Submits a turn and resolves with its serialized outcome
    /// (`{status: "completed"|"failed"|"cancelled", ...}`), settling with
    /// `{"status":"cancelled"}` when the session is deleted or the window cleaned up.
    pub async fn run_for(
        &self,
        window: &str,
        session_id: SessionId,
        input: TurnInput,
    ) -> Result<Value> {
        let (_turn_id, rx) = self.submit_admitted(window, session_id, input, true)?;
        let rx = rx.expect("run waiter requested");
        Ok(rx
            .await
            .unwrap_or(serde_json::json!({"status": "cancelled"})))
    }

    /// Cancels a turn on a window-owned session.
    pub fn cancel_for(&self, window: &str, session_id: SessionId, turn_id: TurnId) -> Result<()> {
        self.ensure_owner(window, session_id)?;
        self.runtime.session(session_id)?.cancel(turn_id)
    }

    /// Sets or clears the temporary session context for a window-owned session.
    pub fn set_context_for(
        &self,
        window: &str,
        session_id: SessionId,
        context: Option<String>,
    ) -> Result<()> {
        self.ensure_owner(window, session_id)?;
        self.runtime.session(session_id)?.set_context(context)
    }

    /// Exports committed messages of a window-owned session.
    pub fn export_for(&self, window: &str, session_id: SessionId) -> Result<Vec<Message>> {
        self.ensure_owner(window, session_id)?;
        Ok(self.runtime.session(session_id)?.export_messages())
    }

    /// Completes a pending host-tool invocation only if it belongs to this window.
    pub fn complete_tool_for(
        &self,
        window: &str,
        invocation_id: InvocationId,
        output: ToolOutput,
    ) -> Result<()> {
        output.validate()?;
        let info = {
            let inner = self.lock();
            inner
                .pending
                .get(&invocation_id)
                .map(|p| PendingInvocation {
                    session_id: p.session_id,
                    window: p.window.clone(),
                })
        };
        let info = info.ok_or_else(|| AxiomError::not_found("invocation not found"))?;
        if info.window != window {
            return Err(AxiomError::not_found(
                "invocation not found for this window",
            ));
        }
        let result = self.runtime.complete_tool(invocation_id, output);
        self.lock().pending.remove(&invocation_id);
        result
    }

    /// Emits a `tool.progress` delta for an invocation owned by this window.
    pub fn tool_progress_for(
        &self,
        window: &str,
        invocation_id: InvocationId,
        delta: &str,
    ) -> Result<()> {
        let info = {
            let inner = self.lock();
            inner
                .pending
                .get(&invocation_id)
                .map(|p| PendingInvocation {
                    session_id: p.session_id,
                    window: p.window.clone(),
                })
        };
        let info = info.ok_or_else(|| AxiomError::not_found("invocation not found"))?;
        if info.window != window {
            return Err(AxiomError::not_found(
                "invocation not found for this window",
            ));
        }
        self.runtime.tool_progress(invocation_id, delta)
    }

    /// Cancels one active invocation on a window-owned session.
    pub fn cancel_invocation_for(
        &self,
        window: &str,
        session_id: SessionId,
        invocation_id: InvocationId,
    ) -> Result<()> {
        self.ensure_owner(window, session_id)?;
        self.runtime.cancel_invocation(session_id, invocation_id)
    }

    /// Registers a host hook owned by the given window.
    pub fn hook_register_for(&self, window: &str, config: HookConfig) -> Result<HookId> {
        let id = self.runtime.register_host_hook(config)?;
        self.lock().hook_owners.insert(id, window.to_owned());
        Ok(id)
    }

    /// Ensures the single shared approval hook exists and registers this window's entry.
    ///
    /// The runtime hook is registered once with an empty `auto_allow` so every gated call
    /// becomes a `hook.request`; each window keeps its own auto-allow list and approval sink
    /// (defaults: `["read"]` and no sink). Idempotent per window and does not reset an existing
    /// window's policy or sink.
    pub fn ensure_approval_hook(&self, window: &str) -> Result<HookId> {
        let _init = self.approval_init.lock().unwrap_or_else(|e| e.into_inner());
        {
            let mut inner = self.lock();
            if let Some(state) = &mut inner.approval {
                let hook_id = state.hook_id;
                state
                    .windows
                    .entry(window.to_owned())
                    .or_insert_with(|| ApprovalWindowState {
                        auto_allow: vec!["read".to_owned()],
                        sink: None,
                    });
                return Ok(hook_id);
            }
        }
        let hook_id = self.runtime.register_host_hook(HookConfig {
            kind: axiom_core::config::HookKind::OnToolCall,
            approval_policy: Some(axiom_core::config::ApprovalPolicyConfig { auto_allow: vec![] }),
        })?;
        let mut windows = HashMap::new();
        windows.insert(
            window.to_owned(),
            ApprovalWindowState {
                auto_allow: vec!["read".to_owned()],
                sink: None,
            },
        );
        self.lock().approval = Some(ApprovalHookState { hook_id, windows });
        Ok(hook_id)
    }

    /// Replaces the calling window's auto-allow risk list (default `["read"]`).
    pub fn set_auto_allow_for(&self, window: &str, risks: Vec<String>) -> Result<()> {
        for risk in &risks {
            if !matches!(risk.as_str(), "read" | "write" | "destructive") {
                return Err(AxiomError::invalid_argument(format!(
                    "unknown action risk {risk:?}"
                )));
            }
        }
        let mut inner = self.lock();
        let state = inner
            .approval
            .as_mut()
            .ok_or_else(|| AxiomError::invalid_state("approval hook is not registered"))?;
        let window_state = state.windows.get_mut(window).ok_or_else(|| {
            AxiomError::not_found("approval hook not initialized for this window")
        })?;
        window_state.auto_allow = risks;
        Ok(())
    }

    /// Installs the approval sink (a serialized event batch sink) for the calling window.
    /// Approval `hook.request` events owned by that window that are not auto-allowed are
    /// forwarded there; the host answers them with [`AgentState::hook_respond_for`].
    pub fn set_approval_sink(&self, window: &str, sink: Option<Sink>) -> Result<()> {
        let mut inner = self.lock();
        let state = inner
            .approval
            .as_mut()
            .ok_or_else(|| AxiomError::invalid_state("approval hook is not registered"))?;
        let window_state = state.windows.get_mut(window).ok_or_else(|| {
            AxiomError::not_found("approval hook not initialized for this window")
        })?;
        window_state.sink = sink;
        Ok(())
    }

    /// Registers a host action (tool plus approval metadata) owned by the calling window.
    ///
    /// Delegates to [`Runtime::register_action`]; window ownership is recorded so
    /// [`AgentState::cleanup_window`] unregisters the action when the window dies.
    pub fn register_action_for(
        &self,
        window: &str,
        action: axiom_core::config::ActionConfig,
    ) -> Result<()> {
        let name = action.tool.name.clone();
        self.runtime.register_action(action)?;
        self.lock().actions.insert(name, window.to_owned());
        Ok(())
    }

    /// Unregisters a host action owned by the calling window.
    pub fn unregister_action_for(&self, window: &str, name: &str) -> Result<()> {
        {
            let mut inner = self.lock();
            match inner.actions.get(name) {
                Some(owner) if owner == window => {
                    inner.actions.remove(name);
                }
                _ => return Err(AxiomError::not_found("action not found for this window")),
            }
        }
        self.runtime.unregister_action(name)
    }

    /// Installs the factory that creates sinks for auto-subscribed child sessions.
    ///
    /// When set, a `subagent.started` event on any subscribed stream automatically
    /// subscribes the child session and forwards its events to the factory-produced sink
    /// (default: disabled; child streams are subscribed explicitly by the host). Child
    /// events never mirror into the parent stream (frozen decision #11).
    pub fn set_child_sink_factory(&self, factory: Option<ChildSinkFactory>) {
        self.lock().child_sink_factory = factory;
    }

    /// Unregisters a host hook only when it belongs to the calling window.
    pub fn hook_unregister_for(&self, window: &str, hook_id: HookId) -> Result<()> {
        {
            let mut inner = self.lock();
            match inner.hook_owners.get(&hook_id) {
                Some(owner) if owner == window => {
                    inner.hook_owners.remove(&hook_id);
                }
                _ => return Err(AxiomError::not_found("hook not found for this window")),
            }
        }
        self.runtime.unregister_host_hook(hook_id)
    }

    /// Answers a pending `hook.request` only when it belongs to the calling window.
    pub fn hook_respond_for(
        &self,
        window: &str,
        request_id: HookRequestId,
        response: HookResponse,
    ) -> Result<()> {
        let info = {
            let inner = self.lock();
            inner
                .pending_hooks
                .get(&request_id)
                .map(|p| (p.session_id, p.window.clone()))
        };
        let (_, owner) = info.ok_or_else(|| AxiomError::not_found("hook request not found"))?;
        if owner != window {
            return Err(AxiomError::not_found(
                "hook request not found for this window",
            ));
        }
        let result = self.runtime.hook_respond(request_id, response);
        let keep_pending = matches!(&result, Err(e) if e.code == ErrorCode::InvalidArgument);
        if !keep_pending {
            self.lock().pending_hooks.remove(&request_id);
        }
        result
    }

    /// Deletes an idle window-owned session, then stops its subscription task.
    pub async fn delete_for(&self, window: &str, session_id: SessionId) -> Result<()> {
        self.ensure_owner(window, session_id)?;
        self.runtime.delete_session(session_id)?;
        self.stop_subscription(session_id).await;
        let mut inner = self.lock();
        inner.owners.remove(&session_id);
        inner.pending.retain(|_, p| p.session_id != session_id);
        inner
            .pending_hooks
            .retain(|_, p| p.session_id != session_id);
        inner.active_turns.remove(&session_id);
        inner.auto_subscribed.remove(&session_id);
        settle_runs(&mut inner, session_id);
        Ok(())
    }

    async fn stop_subscription(&self, session_id: SessionId) {
        let sub = self.lock().subscriptions.remove(&session_id);
        if let Some(sub) = sub {
            sub.cancel.cancel();
            let _ = sub.join.await;
        }
    }

    /// Starts (or replaces) the single consumer task for a session and forwards batches to `sink`.
    ///
    /// The task uses `next_batch().await` and is driven by the async runtime; it never blocks a
    /// UI thread and never mirrors child session events into the parent stream.
    pub async fn subscribe_with_sink(
        &self,
        window: &str,
        session_id: SessionId,
        after_seq: u64,
        sink: Sink,
    ) -> Result<()> {
        // Boxed to break the recursive type chain: a pump may spawn a child
        // subscription, which spawns another pump.
        let state = self.clone();
        let window = window.to_owned();
        let fut: futures::future::BoxFuture<'static, Result<()>> = Box::pin(async move {
            state
                .start_subscription(&window, session_id, after_seq, sink)
                .await
        });
        fut.await
    }

    /// Inner subscription setup for [`AgentState::subscribe_with_sink`]; never call directly.
    async fn start_subscription(
        &self,
        window: &str,
        session_id: SessionId,
        after_seq: u64,
        sink: Sink,
    ) -> Result<()> {
        self.ensure_owner(window, session_id)?;
        self.stop_subscription(session_id).await;
        let stream = self.runtime.session(session_id)?.subscribe(after_seq)?;
        let cancel = CancellationToken::new();
        let task_cancel = cancel.clone();
        let state = self.clone();
        let window_label = window.to_owned();
        let sink_for_task = sink.clone();
        let join = tokio::spawn(pump_future(
            state,
            window_label,
            session_id,
            stream,
            task_cancel,
            sink_for_task,
        ));
        let mut inner = self.lock();
        inner
            .subscriptions
            .insert(session_id, Subscription { cancel, join });
        Ok(())
    }

    /// Records ownership/lifecycle under the lock and returns work the pump must run
    /// outside it: approval responses/forwards and child auto-subscriptions.
    fn observe_events(
        &self,
        window: &str,
        session_id: SessionId,
        batch: &[Arc<Event>],
    ) -> Vec<AutoAction> {
        let mut actions = Vec::new();
        let mut child_candidates: Vec<SessionId> = Vec::new();
        {
            let _admission = self
                .turn_admission
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let mut inner = self.lock();
            for event in batch {
                match &event.kind {
                    EventKind::TurnStarted(data) => {
                        let _ = data;
                        if let Some(turn_id) = event.turn_id {
                            inner
                                .active_turns
                                .entry(session_id)
                                .or_default()
                                .insert(turn_id);
                        }
                    }
                    EventKind::TurnCompleted(_)
                    | EventKind::TurnFailed(_)
                    | EventKind::TurnCancelled(_) => {
                        match event.turn_id {
                            Some(turn_id) => {
                                if let Some(turns) = inner.active_turns.get_mut(&session_id) {
                                    turns.remove(&turn_id);
                                    if turns.is_empty() {
                                        inner.active_turns.remove(&session_id);
                                    }
                                }
                                // Settle the `axiom_run` waiter registered with admission.
                                if inner.run_pending.remove(&turn_id).is_some() {
                                    let outcome = outcome_json(&event.kind);
                                    if let Some(waiter) = inner.run_waiters.remove(&turn_id) {
                                        let _ = waiter.tx.send(outcome);
                                    }
                                }
                            }
                            None => {
                                inner.active_turns.remove(&session_id);
                            }
                        }
                        inner.pending.retain(|_, p| p.session_id != session_id);
                        inner
                            .pending_hooks
                            .retain(|_, p| p.session_id != session_id);
                    }
                    EventKind::SubagentStarted(data) => {
                        inner
                            .owners
                            .entry(data.child_session_id)
                            .or_insert_with(|| window.to_owned());
                        if !inner.subscriptions.contains_key(&data.child_session_id)
                            && !inner.auto_subscribed.contains(&data.child_session_id)
                        {
                            child_candidates.push(data.child_session_id);
                        }
                    }
                    EventKind::ToolInvocationRequested(data) => {
                        inner.pending.insert(
                            data.invocation_id,
                            PendingInvocation {
                                session_id,
                                window: window.to_owned(),
                            },
                        );
                    }
                    EventKind::ToolCompleted(data) => {
                        inner.pending.remove(&data.invocation_id);
                    }
                    EventKind::HookRequest(data) => {
                        inner.pending_hooks.insert(
                            data.request_id,
                            PendingHook {
                                session_id,
                                window: window.to_owned(),
                            },
                        );
                        // Approval-gated calls answered by policy or forwarded to the sink.
                        if let Some(approval) = &inner.approval
                            && approval.hook_id == data.hook_id
                            && let Some(risk) = data
                                .payload
                                .get("approval")
                                .and_then(|a| a.get("risk"))
                                .and_then(Value::as_str)
                        {
                            // Policy and sink come from the event's window; a missing entry
                            // fails closed instead of inheriting another window's config.
                            let window_state = approval.windows.get(window);
                            if window_state.is_some_and(|state| {
                                state.auto_allow.iter().any(|allowed| allowed == risk)
                            }) {
                                actions.push(AutoAction::RespondApproval {
                                    request_id: data.request_id,
                                    window: window.to_owned(),
                                    response: HookResponse::from_result(serde_json::json!({})),
                                });
                            } else if let Some(sink) =
                                window_state.and_then(|state| state.sink.clone())
                            {
                                actions.push(AutoAction::ForwardApproval {
                                    sink,
                                    batch: vec![Arc::clone(event)],
                                });
                            } else {
                                actions.push(AutoAction::RespondApproval {
                                    request_id: data.request_id,
                                    window: window.to_owned(),
                                    response: HookResponse::from_result(
                                        serde_json::json!({"output": {
                                            "is_error": true,
                                            "error": {
                                                "code": "permission_denied",
                                                "message": "approval required",
                                            },
                                        }}),
                                    ),
                                });
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
        // Resolve child auto-subscription sinks outside the state lock; the pump spawns
        // each subscription as its own task so pump futures stay non-recursive (Send).
        let factory = self.lock().child_sink_factory.clone();
        if let Some(factory) = factory {
            for child in child_candidates {
                if let Some(sink) = factory(window, session_id, child) {
                    actions.push(AutoAction::SubscribeChild { child, sink });
                }
            }
        }
        actions
    }

    fn revoke_session(&self, session_id: SessionId) {
        let turns = {
            let _admission = self
                .turn_admission
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let mut inner = self.lock();
            inner.pending.retain(|_, p| p.session_id != session_id);
            inner
                .pending_hooks
                .retain(|_, p| p.session_id != session_id);
            let turns = inner.active_turns.remove(&session_id).unwrap_or_default();
            inner.subscriptions.remove(&session_id);
            turns
        };
        if let Ok(session) = self.runtime.session(session_id) {
            for turn in turns {
                let _ = session.cancel(turn);
            }
        }
    }

    /// Stops the subscription task of a window-owned session.
    pub async fn unsubscribe_for(&self, window: &str, session_id: SessionId) -> Result<()> {
        self.ensure_owner(window, session_id)?;
        self.stop_subscription(session_id).await;
        Ok(())
    }

    /// Stops every task and cancels active turns owned by a destroyed window.
    pub async fn cleanup_window(&self, window: &str) {
        let admission = self
            .turn_admission
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let approval_init = self.approval_init.lock().unwrap_or_else(|e| e.into_inner());
        let (owned, sessions, subs, hooks, actions, retired_approval_hook) = {
            let mut inner = self.lock();
            let owned: Vec<SessionId> = inner
                .owners
                .iter()
                .filter_map(|(sid, owner)| (owner == window).then_some(*sid))
                .collect();
            let mut subs = Vec::new();
            for sid in &owned {
                if let Some(sub) = inner.subscriptions.remove(sid) {
                    subs.push(sub);
                }
                inner.auto_subscribed.remove(sid);
                settle_runs(&mut inner, *sid);
            }
            let active: Vec<(SessionId, TurnId)> = {
                let mut active = Vec::new();
                for sid in &owned {
                    if let Some(turns) = inner.active_turns.remove(sid) {
                        for turn in turns {
                            active.push((*sid, turn));
                        }
                    }
                }
                active
            };
            for sid in &owned {
                inner.owners.remove(sid);
            }
            inner.pending.retain(|_, p| p.window != window);
            inner.pending_hooks.retain(|_, p| p.window != window);
            let hooks: Vec<HookId> = inner
                .hook_owners
                .iter()
                .filter_map(|(id, owner)| (owner == window).then_some(*id))
                .collect();
            for id in &hooks {
                inner.hook_owners.remove(id);
            }
            let actions: Vec<String> = inner
                .actions
                .iter()
                .filter_map(|(name, owner)| (owner == window).then_some(name.clone()))
                .collect();
            for name in &actions {
                inner.actions.remove(name);
            }
            let remove_approval = if let Some(state) = inner.approval.as_mut() {
                state.windows.remove(window);
                state.windows.is_empty()
            } else {
                false
            };
            let retired_approval_hook = if remove_approval {
                inner.approval.take().map(|state| state.hook_id)
            } else {
                None
            };
            (owned, active, subs, hooks, actions, retired_approval_hook)
        };
        if let Some(hook_id) = retired_approval_hook {
            // Keep `approval_init` held across unregistration so a replacement window
            // cannot register and store a new hook before this one is retired.
            let _ = self.runtime.unregister_host_hook(hook_id);
        }
        drop(approval_init);
        drop(admission);
        let _ = owned;
        for (sid, turn) in sessions {
            if let Ok(session) = self.runtime.session(sid) {
                let _ = session.cancel(turn);
            }
        }
        for sub in subs {
            sub.cancel.cancel();
            let _ = sub.join.await;
        }
        for hook_id in hooks {
            let _ = self.runtime.unregister_host_hook(hook_id);
        }
        for name in actions {
            let _ = self.runtime.unregister_action(&name);
        }
    }

    /// Shuts the underlying runtime down (cancels sessions, wakes streams, reaps the manager).
    pub async fn shutdown(&self) -> Result<()> {
        let subs: Vec<Subscription> = {
            let mut inner = self.lock();
            inner.subscriptions.drain().map(|(_, sub)| sub).collect()
        };
        for sub in subs {
            sub.cancel.cancel();
            let _ = sub.join.await;
        }
        self.runtime.shutdown()
    }
}

/// The single-consumer pump body, boxed so a pump can recursively spawn child pumps
/// (the `BoxFuture` type erases the recursive coroutine shape and restores `Send`).
fn pump_future(
    state: AgentState,
    window: String,
    session_id: SessionId,
    stream: EventStream,
    cancel: CancellationToken,
    sink: Sink,
) -> futures::future::BoxFuture<'static, ()> {
    Box::pin(async move {
        let mut stream = stream;
        loop {
            let batch = tokio::select! {
                biased;
                _ = cancel.cancelled() => break,
                res = stream.next_batch() => match res {
                    Ok(batch) => batch,
                    Err(_) => break,
                },
            };
            let actions = state.observe_events(&window, session_id, &batch);
            for action in actions {
                match action {
                    AutoAction::RespondApproval {
                        request_id,
                        window: owner,
                        response,
                    } => {
                        let state = state.clone();
                        tokio::spawn(async move {
                            let _ = state.hook_respond_for(&owner, request_id, response);
                        });
                    }
                    AutoAction::ForwardApproval { sink, batch } => {
                        // Sink failures are ignored here; the frontend can re-request via
                        // the still-pending hook.request entry.
                        let _ = sink(batch);
                    }
                    AutoAction::SubscribeChild { child, sink } => {
                        let state = state.clone();
                        let owner = window.clone();
                        tokio::spawn(async move {
                            // Ownership was registered under the lock in observe_events;
                            // a later explicit subscription replaces this task's pump.
                            if state
                                .subscribe_with_sink(&owner, child, 0, sink)
                                .await
                                .is_ok()
                            {
                                state.lock().auto_subscribed.insert(child);
                            }
                        });
                    }
                }
            }
            let observer = state.lock().observer.clone();
            if let Some(observer) = observer {
                observer(&batch);
            }
            if sink(batch.clone()).is_err() {
                // Delivery failed (window destroyed / channel closed): stop and revoke
                // pending calls.
                state.revoke_session(session_id);
                break;
            }
        }
        drop(stream);
    })
}

/// Settles every in-flight `axiom_run` waiter of a session with
/// `{"status":"cancelled"}` (session deleted, window cleaned up, or revoked).
fn settle_runs(inner: &mut StateInner, session_id: SessionId) {
    let turns: Vec<TurnId> = inner
        .run_pending
        .iter()
        .filter(|(_, (sid, _))| *sid == session_id)
        .map(|(turn, _)| *turn)
        .collect();
    for turn in turns {
        inner.run_pending.remove(&turn);
        if let Some(waiter) = inner.run_waiters.remove(&turn) {
            let _ = waiter.tx.send(serde_json::json!({"status": "cancelled"}));
        }
    }
}

/// Error helper used by adapters that need a stable code.
pub fn invalid_argument(message: impl Into<String>) -> AxiomError {
    AxiomError::new(ErrorCode::InvalidArgument, message)
}

/// Serializes a terminal event kind into the `axiom_run` outcome shape
/// (`{status, reason?, final_message?, usage?, error?}`), matching the Node
/// `TurnOutcome` wire fields.
fn outcome_json(kind: &EventKind) -> Value {
    match kind {
        EventKind::TurnCompleted(data) => serde_json::json!({
            "status": "completed",
            "reason": data.reason,
            "final_message": data.final_message,
            "usage": data.usage,
        }),
        EventKind::TurnFailed(data) => serde_json::json!({
            "status": "failed",
            "error": data.error,
        }),
        EventKind::TurnCancelled(_) => serde_json::json!({"status": "cancelled"}),
        other => {
            let _ = other;
            serde_json::json!({"status": "cancelled"})
        }
    }
}

/// Re-exported helper for host setup.
pub fn profile_with_provider(
    provider_id: impl Into<String>,
    model: impl Into<String>,
) -> AgentProfile {
    AgentProfile::new(provider_id, model)
}
