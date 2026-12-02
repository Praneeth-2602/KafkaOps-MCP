from enum import StrEnum

from pydantic import BaseModel, ConfigDict


class ErrorCode(StrEnum):
    CLUSTER_UNREACHABLE = "CLUSTER_UNREACHABLE"
    TIMEOUT = "TIMEOUT"
    AUTH_FAILED = "AUTH_FAILED"
    POLICY_DENIED = "POLICY_DENIED"
    GROUP_NOT_FOUND = "GROUP_NOT_FOUND"
    TOPIC_NOT_FOUND = "TOPIC_NOT_FOUND"
    PLAN_EXPIRED = "PLAN_EXPIRED"
    PRECONDITION_FAILED = "PRECONDITION_FAILED"


_RETRYABLE = {
    ErrorCode.CLUSTER_UNREACHABLE: True,
    ErrorCode.TIMEOUT: True,
    ErrorCode.AUTH_FAILED: False,
    ErrorCode.POLICY_DENIED: False,
    ErrorCode.GROUP_NOT_FOUND: False,
    ErrorCode.TOPIC_NOT_FOUND: False,
    ErrorCode.PLAN_EXPIRED: False,
    ErrorCode.PRECONDITION_FAILED: False,
}


class ToolError(BaseModel):
    model_config = ConfigDict(extra="forbid")

    code: ErrorCode
    retryable: bool
    message: str
    hint: str


class KafkaOpsError(Exception):
    def __init__(self, tool_error: ToolError, partial: dict | None = None) -> None:
        super().__init__(tool_error.message)
        self.tool_error = tool_error
        self.partial = partial


def tool_error(code: ErrorCode, message: str, hint: str) -> ToolError:
    return ToolError(code=code, retryable=_RETRYABLE[code], message=message, hint=hint)
