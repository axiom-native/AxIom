"""Error types shared by the Python host binding."""

from __future__ import annotations

from typing import Any


class AxiomError(Exception):
    """Structured AxIom error with stable string code and optional diagnostics."""

    __slots__ = ("code", "message", "network", "retry_after_ms", "status")

    def __init__(
        self,
        code: str,
        message: str,
        *,
        status: int | None = None,
        network: bool | None = None,
        retry_after_ms: int | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.status = status
        self.network = network
        self.retry_after_ms = retry_after_ms

    def __str__(self) -> str:
        return self.message

    def to_dict(self) -> dict[str, Any]:
        """Return the wire error object, omitting absent optional diagnostics."""
        data: dict[str, Any] = {"code": self.code, "message": self.message}
        if self.status is not None:
            data["status"] = self.status
        if self.network is not None:
            data["network"] = self.network
        if self.retry_after_ms is not None:
            data["retry_after_ms"] = self.retry_after_ms
        return data

    @classmethod
    def from_dict(cls, data: Any) -> AxiomError:
        """Build an error from a decoded JSON object, tolerating missing fields."""
        if not isinstance(data, dict):
            return cls("internal", "native library returned an invalid error")
        raw_code = data.get("code")
        raw_message = data.get("message")
        code = raw_code if isinstance(raw_code, str) and raw_code else "internal"
        message = raw_message if isinstance(raw_message, str) else "native call failed"
        raw_status = data.get("status")
        status = raw_status if type(raw_status) is int else None
        raw_network = data.get("network")
        network = raw_network if type(raw_network) is bool else None
        raw_retry = data.get("retry_after_ms")
        retry_after_ms = raw_retry if type(raw_retry) is int and raw_retry >= 0 else None
        return cls(
            code,
            message,
            status=status,
            network=network,
            retry_after_ms=retry_after_ms,
        )
