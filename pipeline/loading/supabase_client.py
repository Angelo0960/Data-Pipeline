"""Server-side Supabase REST client used only by the Loading stage."""
from __future__ import annotations

import http.client
import json
import os
import re
import ssl
import time
from dataclasses import dataclass
from typing import Any, Callable
from urllib.parse import urlsplit


@dataclass(frozen=True)
class HttpResponse:
    status: int
    body: bytes
    headers: dict[str, str]


class SupabaseApiError(RuntimeError):
    """Sanitized HTTP/RPC failure with retry-safety metadata."""

    def __init__(
        self,
        message: str,
        *,
        code: str = "SUPABASE_API_ERROR",
        status_code: int | None = None,
        ambiguous: bool = False,
        retryable: bool = False,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.status_code = status_code
        self.ambiguous = ambiguous
        self.retryable = retryable


def _sanitize(value: Any, secret: str) -> str:
    text = str(value or "")
    if secret:
        text = text.replace(secret, "[REDACTED]")
    text = re.sub(r"(?i)(password|api[_-]?key|token|secret)\s*[:=]\s*[^\s,;]+", r"\1=[REDACTED]", text)
    text = re.sub(r"(://[^:/\s]+:)[^@/\s]+@", r"\1[REDACTED]@", text)
    return text[:1000]


def _http_transport(
    method: str,
    url: str,
    headers: dict[str, str],
    body: bytes | None,
    connect_timeout: float,
    request_timeout: float,
) -> HttpResponse:
    parsed = urlsplit(url)
    if parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password or parsed.fragment:
        raise SupabaseApiError("Supabase API URL must be an HTTPS project URL", code="INVALID_API_URL")
    connection = http.client.HTTPSConnection(
        parsed.hostname,
        parsed.port or 443,
        timeout=connect_timeout,
        context=ssl.create_default_context(),
    )
    try:
        connection.connect()
        if connection.sock is not None:
            connection.sock.settimeout(request_timeout)
        path = parsed.path or "/"
        if parsed.query:
            path += f"?{parsed.query}"
        connection.request(method, path, body=body, headers=headers)
        response = connection.getresponse()
        return HttpResponse(response.status, response.read(), dict(response.getheaders()))
    finally:
        connection.close()


Transport = Callable[[str, str, dict[str, str], bytes | None, float, float], Any]


class SupabaseApiClient:
    """Minimal, bounded-time client for Supabase PostgREST RPC calls."""

    def __init__(
        self,
        project_url: str,
        secret_key: str,
        *,
        connect_timeout: float = 5.0,
        request_timeout: float = 60.0,
        transport: Transport | None = None,
    ) -> None:
        self.project_url = project_url.strip().rstrip("/")
        self.secret_key = secret_key.strip()
        parsed = urlsplit(self.project_url)
        if parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password or parsed.query or parsed.fragment:
            raise SupabaseApiError("PIPELINE_SUPABASE_URL must be an HTTPS Supabase project URL", code="INVALID_API_URL")
        if not self.secret_key:
            raise SupabaseApiError("Set PIPELINE_SUPABASE_SECRET_KEY (or the documented legacy service-role alternative)", code="MISSING_API_KEY")
        if connect_timeout <= 0 or request_timeout <= 0:
            raise ValueError("Supabase connection and request timeouts must be positive")
        self.connect_timeout = float(connect_timeout)
        self.request_timeout = float(request_timeout)
        self._transport = transport or _http_transport

    @classmethod
    def from_env(cls, *, transport: Transport | None = None) -> "SupabaseApiClient":
        project_url = os.getenv("PIPELINE_SUPABASE_URL", "").strip()
        secret_key = (
            os.getenv("PIPELINE_SUPABASE_SECRET_KEY", "").strip()
            or os.getenv("PIPELINE_SUPABASE_SERVICE_ROLE_KEY", "").strip()
        )
        if not project_url:
            raise SupabaseApiError("Set PIPELINE_SUPABASE_URL for the destination Loading project", code="MISSING_API_URL")
        connect_timeout = float(os.getenv("PIPELINE_SUPABASE_CONNECT_TIMEOUT_SECONDS", "5"))
        request_timeout = float(os.getenv("PIPELINE_SUPABASE_REQUEST_TIMEOUT_SECONDS", "60"))
        return cls(
            project_url,
            secret_key,
            connect_timeout=connect_timeout,
            request_timeout=request_timeout,
            transport=transport,
        )

    def rpc(
        self,
        function_name: str,
        params: dict[str, Any],
        *,
        read_only: bool = False,
        max_retries: int = 2,
    ) -> Any:
        if not re.fullmatch(r"[a-z][a-z0-9_]{0,62}", function_name):
            raise ValueError("Invalid RPC function name")
        url = f"{self.project_url}/rest/v1/rpc/{function_name}"
        body = json.dumps(params, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        headers = {
            "apikey": self.secret_key,
            "Accept": "application/json",
            "Content-Type": "application/json",
            "User-Agent": "Data-Pipeline-Loading/1.0",
        }
        # New Supabase secret keys are opaque. Legacy service-role keys are JWTs.
        if not self.secret_key.startswith("sb_secret_"):
            headers["Authorization"] = f"Bearer {self.secret_key}"
        attempts = max(1, max_retries) if read_only else 1
        for attempt in range(attempts):
            try:
                response = self._transport(
                    "POST", url, headers, body, self.connect_timeout, self.request_timeout
                )
            except (TimeoutError, OSError, http.client.HTTPException) as exc:
                code = "API_TIMEOUT" if isinstance(exc, TimeoutError) else "API_CONNECTION"
                if read_only and attempt + 1 < attempts:
                    time.sleep(min(0.25 * (2**attempt), 1.0))
                    continue
                # A write timeout is ambiguous; callers must resolve by load_run_id.
                raise SupabaseApiError(
                    "Supabase API request timed out" if code == "API_TIMEOUT" else "Could not connect to Supabase API",
                    code=code,
                    ambiguous=not read_only,
                    retryable=read_only,
                ) from exc
            status = int(response.status)
            raw = response.body.decode("utf-8", errors="replace")
            if not 200 <= status < 300:
                detail: Any = {}
                try:
                    detail = json.loads(raw)
                except json.JSONDecodeError:
                    pass
                if not isinstance(detail, dict):
                    detail = {}
                code = str(detail.get("code") or f"HTTP_{status}")[:64]
                message = _sanitize(detail.get("message") or detail.get("details") or f"Supabase API returned HTTP {status}", self.secret_key)
                if read_only and status in {429, 502, 503, 504} and attempt + 1 < attempts:
                    time.sleep(min(0.25 * (2**attempt), 1.0))
                    continue
                raise SupabaseApiError(
                    message,
                    code=code,
                    status_code=status,
                    ambiguous=not read_only and status >= 500,
                    retryable=read_only and status in {429, 502, 503, 504},
                )
            try:
                result = json.loads(raw) if raw else None
            except json.JSONDecodeError as exc:
                raise SupabaseApiError("Supabase RPC returned invalid JSON", code="INVALID_RPC_RESPONSE") from exc
            return result
        raise SupabaseApiError("Supabase API request failed", code="API_RETRY_EXHAUSTED", retryable=True)

    def check_connection(self, contract: dict[str, Any]) -> dict[str, Any]:
        result = self.rpc("pipeline_load_preflight", {"p_contract": contract}, read_only=True)
        if not isinstance(result, dict) or result.get("status") != "PASS":
            raise SupabaseApiError("Loading RPC preflight did not confirm destination readiness", code="PREFLIGHT_FAILED")
        return result


__all__ = ["HttpResponse", "SupabaseApiClient", "SupabaseApiError"]
