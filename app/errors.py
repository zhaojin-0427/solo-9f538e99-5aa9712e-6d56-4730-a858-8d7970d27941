"""全局领域错误 -> HTTP 响应由 main.py 的异常处理器统一转换。"""
from __future__ import annotations

from typing import Any


class ApiError(Exception):
    def __init__(
        self,
        status_code: int,
        code: str,
        message: str,
        details: Any = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message
        self.details = details


class NotFound(ApiError):
    def __init__(self, code: str = "NOT_FOUND", message: str = "资源不存在", details: Any = None):
        super().__init__(404, code, message, details)


class Conflict(ApiError):
    def __init__(self, code: str = "CONFLICT", message: str = "请求与当前状态冲突", details: Any = None):
        super().__init__(409, code, message, details)
