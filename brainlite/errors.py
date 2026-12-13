"""Safe, protocol-level errors shared by MCP handlers and the local CLI."""
from typing import Any


class ToolError(Exception):
    def __init__(self, code: str, message: str | None = None, **extras: Any) -> None:
        self.code = code
        self.message = message or code.replace("_", " ")
        self.extras = extras
        super().__init__(self.message)

    def document(self) -> dict[str, Any]:
        return {"error": self.code, "code": self.code, "message": self.message,
                "retryable": False, **self.extras}
