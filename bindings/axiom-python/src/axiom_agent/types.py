"""Static typing mirrors of the AxIom wire schema v2 and host configuration.

Values crossing the binding are always plain ``dict``/``list`` JSON objects;
these ``TypedDict`` definitions add editor/type-checker hints only. They do not
validate, default, or convert runtime data, so new fields added within schema
version 2 remain readable.
"""

from dataclasses import dataclass
from typing import Any, Literal, NotRequired, TypeAlias, TypedDict

JsonObject: TypeAlias = dict[str, Any]
JsonValue: TypeAlias = None | bool | int | float | str | list["JsonValue"] | dict[str, "JsonValue"]


class RetryConfig(TypedDict, total=False):
    max_retries: int
    base_delay_ms: int
    max_delay_ms: int


class RuntimeConfig(TypedDict, total=False):
    worker_threads: int
    event_capacity: int
    max_subagent_depth: int
    max_concurrent_subagents: int
    providers: list["ProviderConfig"]
    retry: RetryConfig
    diagnostics: bool


ProviderKind: TypeAlias = Literal["openai-compatible", "anthropic"]


class ProviderConfig(TypedDict):
    id: str
    kind: ProviderKind
    api_key: str
    base_url: NotRequired[str]
    headers: NotRequired[dict[str, str]]
    preserve_thinking: NotRequired[bool]


class BridgeConfig(TypedDict):
    id: str


ImageDetail: TypeAlias = Literal["low", "high", "auto"]
ImageMediaType: TypeAlias = Literal["image/png", "image/jpeg", "image/webp", "image/gif"]


class ImageSource(TypedDict):
    kind: Literal["base64"]
    media_type: ImageMediaType
    data: str


class ImagePart(TypedDict):
    type: Literal["image"]
    source: ImageSource
    detail: NotRequired[ImageDetail]


class TextPart(TypedDict):
    type: Literal["text"]
    text: str


ContentPart: TypeAlias = TextPart | ImagePart


class TurnInput(TypedDict):
    text: str
    images: NotRequired[list[ImagePart]]


class ToolSpec(TypedDict):
    name: str
    description: str
    parameters: JsonObject


class AxiomErrorShape(TypedDict):
    code: str
    message: str
    status: NotRequired[int]
    network: NotRequired[bool]
    retry_after_ms: NotRequired[int]


class ProviderError(TypedDict):
    code: Literal["provider_error"]
    message: str
    status: NotRequired[int]
    network: NotRequired[bool]
    retry_after_ms: NotRequired[int]


class ToolOutputSuccess(TypedDict):
    is_error: Literal[False]
    result: Any


class ToolOutputFailure(TypedDict):
    is_error: Literal[True]
    error: AxiomErrorShape


ToolOutput: TypeAlias = ToolOutputSuccess | ToolOutputFailure
StreamChunk: TypeAlias = JsonObject


class Usage(TypedDict):
    input_tokens: int
    output_tokens: int


class ToolCall(TypedDict):
    id: str
    name: str
    arguments: Any


MessageRole: TypeAlias = Literal["system", "user", "assistant", "tool"]


class Message(TypedDict):
    role: MessageRole
    content: list[ContentPart]
    tool_calls: list[ToolCall]
    tool_call_id: NotRequired[str]
    name: NotRequired[str]
    anthropic_blocks: NotRequired[list[Any]]


class ChatRequest(TypedDict):
    model: str
    messages: list[Message]
    tools: list[ToolSpec]
    params: JsonObject


TurnPolicy: TypeAlias = Literal["reject", "fifo"]


class ContextBudget(TypedDict):
    max_input_tokens: int


class AgentProfile(TypedDict):
    provider_id: str
    model: str
    system_prompt: NotRequired[str]
    params: NotRequired[JsonObject]
    tools: NotRequired[list[str]]
    max_iterations: NotRequired[int]
    tool_concurrency: NotRequired[int]
    turn_policy: NotRequired[TurnPolicy]
    context_budget: NotRequired[ContextBudget]


class SessionConfig(TypedDict):
    profile: AgentProfile
    initial_messages: NotRequired[list[Message]]


class SessionRestore(TypedDict):
    session_id: int
    profile: AgentProfile
    messages: list[Message]


class SessionInfo(TypedDict):
    session_id: int
    profile: AgentProfile


HookKind: TypeAlias = Literal[
    "prompt_source",
    "before_iteration",
    "on_tool_call",
    "after_iteration",
    "tool_provider",
]
ActionRisk: TypeAlias = Literal["read", "write", "destructive"]


class ApprovalPolicyConfig(TypedDict, total=False):
    auto_allow: list[ActionRisk]


class HookConfig(TypedDict):
    kind: HookKind
    approval_policy: NotRequired[ApprovalPolicyConfig]


class ActionConfig(TypedDict):
    tool: ToolSpec
    title: NotRequired[str]
    risk: ActionRisk


class HookCall(TypedDict):
    id: str
    name: str
    arguments: JsonObject


class ApprovalMetadata(TypedDict):
    title: str
    risk: ActionRisk


class HookRequestPayload(TypedDict, total=False):
    invocation_id: int
    tool_call_id: str
    call: HookCall
    approval: ApprovalMetadata


class HookResponse(TypedDict, total=False):
    result: Any
    error: AxiomErrorShape


# ---------------------------------------------------------------------------
# Events (schema version 2)
# ---------------------------------------------------------------------------


class SessionCreatedData(TypedDict):
    session_id: int
    parent_session_id: NotRequired[int]
    profile: AgentProfile


class TurnStartedData(TypedDict):
    turn_id: int


class IterationStartedData(TypedDict):
    turn_id: int
    iteration: int


class DeltaData(TypedDict):
    delta: str


class MessageCompletedData(TypedDict):
    message: Message


class ToolInvocationRequestedData(TypedDict):
    invocation_id: int
    tool_call_id: str
    tool_name: str
    arguments: Any


class ToolProgressData(TypedDict):
    invocation_id: int
    tool_call_id: str
    delta: str


class ToolCompletedData(TypedDict):
    invocation_id: int
    tool_call_id: str
    is_error: bool
    result: NotRequired[Any]
    error: NotRequired[AxiomErrorShape]


class HookRequestData(TypedDict):
    hook_id: int
    request_id: int
    kind: HookKind
    payload: HookRequestPayload


class ProviderRequestData(TypedDict):
    request_id: int
    provider_id: str
    request: ChatRequest


class ProviderRetryData(TypedDict):
    attempt: int
    delay_ms: int
    error: ProviderError


class TurnCompletedData(TypedDict):
    reason: Literal["complete", "max_iterations"]
    final_message: Message
    usage: Usage


class TurnFailedData(TypedDict):
    error: AxiomErrorShape


class TurnCancelledData(TypedDict):
    turn_id: int


SubagentTerminalStatus: TypeAlias = Literal["completed", "failed", "cancelled"]


class SubagentStartedData(TypedDict):
    parent_session_id: int
    child_session_id: int
    invocation_id: int
    status: Literal["running"]


class SubagentFinishedData(TypedDict):
    parent_session_id: int
    child_session_id: int
    invocation_id: int
    status: SubagentTerminalStatus


LogLevel: TypeAlias = Literal["trace", "debug", "info", "warn", "error"]


@dataclass(frozen=True, slots=True)
class LogRecord:
    """Structured host log record delivered on native threads."""

    level: LogLevel
    target: str
    message: str
    fields: JsonObject


class DiagnosticData(TypedDict):
    level: LogLevel
    target: str
    message: str
    fields: JsonObject


EventType: TypeAlias = Literal[
    "session.created",
    "turn.started",
    "iteration.started",
    "text.delta",
    "reasoning.delta",
    "message.completed",
    "tool.invocation_requested",
    "tool.progress",
    "tool.completed",
    "hook.request",
    "provider.request",
    "provider.retry",
    "turn.completed",
    "turn.failed",
    "turn.cancelled",
    "subagent.started",
    "subagent.finished",
    "diagnostic",
]


class EventTypeMap(TypedDict):
    session_created: SessionCreatedData
    turn_started: TurnStartedData
    iteration_started: IterationStartedData
    text_delta: DeltaData
    reasoning_delta: DeltaData
    message_completed: MessageCompletedData
    tool_invocation_requested: ToolInvocationRequestedData
    tool_progress: ToolProgressData
    tool_completed: ToolCompletedData
    hook_request: HookRequestData
    provider_request: ProviderRequestData
    provider_retry: ProviderRetryData
    turn_completed: TurnCompletedData
    turn_failed: TurnFailedData
    turn_cancelled: TurnCancelledData
    subagent_started: SubagentStartedData
    subagent_finished: SubagentFinishedData
    diagnostic: DiagnosticData


class EventEnvelope(TypedDict):
    schema_version: Literal[2]
    seq: int
    session_id: int
    turn_id: int | None
    ts_ms: int


class SessionCreatedEvent(EventEnvelope):
    type: Literal["session.created"]
    data: SessionCreatedData


class TurnStartedEvent(EventEnvelope):
    type: Literal["turn.started"]
    data: TurnStartedData


class IterationStartedEvent(EventEnvelope):
    type: Literal["iteration.started"]
    data: IterationStartedData


class TextDeltaEvent(EventEnvelope):
    type: Literal["text.delta"]
    data: DeltaData


class ReasoningDeltaEvent(EventEnvelope):
    type: Literal["reasoning.delta"]
    data: DeltaData


class MessageCompletedEvent(EventEnvelope):
    type: Literal["message.completed"]
    data: MessageCompletedData


class ToolInvocationRequestedEvent(EventEnvelope):
    type: Literal["tool.invocation_requested"]
    data: ToolInvocationRequestedData


class ToolProgressEvent(EventEnvelope):
    type: Literal["tool.progress"]
    data: ToolProgressData


class ToolCompletedEvent(EventEnvelope):
    type: Literal["tool.completed"]
    data: ToolCompletedData


class HookRequestEvent(EventEnvelope):
    type: Literal["hook.request"]
    data: HookRequestData


class ProviderRequestEvent(EventEnvelope):
    type: Literal["provider.request"]
    data: ProviderRequestData


class ProviderRetryEvent(EventEnvelope):
    type: Literal["provider.retry"]
    data: ProviderRetryData


class TurnCompletedEvent(EventEnvelope):
    type: Literal["turn.completed"]
    data: TurnCompletedData


class TurnFailedEvent(EventEnvelope):
    type: Literal["turn.failed"]
    data: TurnFailedData


class TurnCancelledEvent(EventEnvelope):
    type: Literal["turn.cancelled"]
    data: TurnCancelledData


class SubagentStartedEvent(EventEnvelope):
    type: Literal["subagent.started"]
    data: SubagentStartedData


class SubagentFinishedEvent(EventEnvelope):
    type: Literal["subagent.finished"]
    data: SubagentFinishedData


class DiagnosticEvent(EventEnvelope):
    type: Literal["diagnostic"]
    data: DiagnosticData


AxiomEvent: TypeAlias = (
    SessionCreatedEvent
    | TurnStartedEvent
    | IterationStartedEvent
    | TextDeltaEvent
    | ReasoningDeltaEvent
    | MessageCompletedEvent
    | ToolInvocationRequestedEvent
    | ToolProgressEvent
    | ToolCompletedEvent
    | HookRequestEvent
    | ProviderRequestEvent
    | ProviderRetryEvent
    | TurnCompletedEvent
    | TurnFailedEvent
    | TurnCancelledEvent
    | SubagentStartedEvent
    | SubagentFinishedEvent
    | DiagnosticEvent
)
Event: TypeAlias = AxiomEvent
