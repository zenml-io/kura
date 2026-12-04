"""Careful HTTP calls for the Kitaru -> Kura write-back scripts.

Shared by `kura_kitaru_writeback.py` (evaluation scores -> Kura annotations) and
`kura_kitaru_rules.py` (Kitaru checks -> Kura saved rules). Both scripts send a
bearer token, so every call here follows the same rules:

- The base URL comes only from a CLI flag or an environment variable, never from
  the data the script reads. Whoever controls the URL receives the token.
- Redirects are never followed. A `3xx` is an error, so the token is never sent
  to the redirect target.
- Any other status outside `2xx` is an error, except statuses a caller lists in
  `allow` (for example `404` when checking whether a trace still exists).
- `429` and `503` (plus any extra statuses a caller names) are retried at most
  `max_retries` times, waiting `Retry-After` seconds: 1 when the header is
  missing, unparsable or not finite, at most 60.
- Error messages quote at most 300 characters of the response body, with control
  characters replaced and every token (plus any `Bearer ...` value) redacted.
- An id from the data goes into a URL path only through `kura_path_id` or
  `kitaru_path_id`, so a `.` or `..` id can never turn into a different endpoint.
"""

from __future__ import annotations

import math
import os
import re
import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import quote, urlsplit

import httpx

ERROR_BODY_CHARS = 300
MAX_RETRY_AFTER_SECONDS = 60.0
RETRY_STATUSES = frozenset({429, 503})
_CONTROL_CHARS = re.compile(r"[\x00-\x1f\x7f-\x9f\u2028\u2029]+")
_BEARER = re.compile(r"(?i)bearer\s+\S+")


class HTTPFailure(RuntimeError):
    """A request failed, or the script is configured in a way that would be unsafe."""


def resolve_base_url(flag: str | None, env: str, default: str | None, flag_name: str) -> str:
    """Return the base URL from the CLI flag, else the environment, else the default.

    Raises:
        HTTPFailure: No URL is configured, or it is not a plain `http(s)://host[:port][/path]`.
    """
    raw = (flag or os.environ.get(env, "") or default or "").strip()
    if not raw:
        raise HTTPFailure(f"no URL configured: pass {flag_name} or set {env}")
    parts = urlsplit(raw)
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise HTTPFailure(f"{env} / {flag_name} must be an http:// or https:// URL")
    if parts.username or parts.password:
        raise HTTPFailure(f"{env} / {flag_name} must not contain credentials; use the token variables")
    if parts.query or parts.fragment:
        raise HTTPFailure(f"{env} / {flag_name} must not contain a query string or fragment")
    return raw.rstrip("/")


def env_token(names: Iterable[str]) -> tuple[str, str]:
    """Return `(variable name, value)` of the first non-empty token variable, else `("", "")`."""
    for name in names:
        value = os.environ.get(name, "").strip()
        if value:
            return name, value
    return "", ""


def redact(text: str, secrets: Iterable[str]) -> str:
    """Replace every secret and every `Bearer ...` value in `text`."""
    for secret in secrets:
        if secret:
            text = text.replace(secret, "[redacted]")
    return _BEARER.sub("Bearer [redacted]", text)


def sanitize(text: str, secrets: Iterable[str]) -> str:
    """Make upstream text safe to print: redact, replace control characters, cut to 300 chars."""
    secrets = list(secrets)
    text = redact(_CONTROL_CHARS.sub(" ", redact(text, secrets)), secrets).strip()
    return text if len(text) <= ERROR_BODY_CHARS else text[:ERROR_BODY_CHARS] + "... (truncated)"


def kura_path_id(value: object, what: str) -> str:
    """A Kura `trace_id` / `thread_id` as one URL path segment, looked up exactly as stored.

    `quote` leaves `.` alone, and `httpx` resolves a `.` or `..` segment the way a
    browser does: `GET /v1/threads/..` would become `GET /v1`. Kura decodes `%2E`
    back to `.`, so a thread really named `..` is still found.

    Raises:
        HTTPFailure: `value` is not a non-empty string.
    """
    if not isinstance(value, str) or not value:
        raise HTTPFailure(f"{what} must be a non-empty string, got {value!r}")
    encoded = quote(value, safe="")
    return encoded.replace(".", "%2E") if value in (".", "..") else encoded


def kitaru_path_id(value: object, what: str) -> str:
    """A Kitaru id (`job_id`, `session_id`, `experiment_id`) as one URL path segment.

    Kitaru ids are UUIDs, so anything that could change which endpoint is called
    (`.`, `..`, a slash or a control character) is refused rather than encoded.

    Raises:
        HTTPFailure: `value` is not a usable Kitaru id.
    """
    if (not isinstance(value, str) or not value or value in (".", "..") or "/" in value or "\\" in value
            or _CONTROL_CHARS.search(value)):
        raise HTTPFailure(f"{what} must be a non-empty id without '/', '\\', control characters, and not "
                          f"'.' or '..'; got {value!r}")
    return quote(value, safe="")


def retry_after(response: httpx.Response) -> float:
    """Seconds to wait from `Retry-After`: 1 when missing, unparsable or not finite; 0..60."""
    try:
        delay = float(response.headers.get("retry-after", "1"))
    except ValueError:
        delay = 1.0
    return min(max(delay, 0.0), MAX_RETRY_AFTER_SECONDS) if math.isfinite(delay) else 1.0


@dataclass
class Service:
    """One upstream API (Kura or Kitaru) with its base URL and bearer token.

    `token_env` and `role_hint` only make error messages actionable; the token
    itself never appears in any message.
    """

    name: str
    base_url: str
    token: str = field(default="", repr=False)
    token_env: str = ""
    role_hint: str = ""
    max_retries: int = 5
    timeout: float = 60.0
    sleep: Callable[[float], None] = field(default=time.sleep, repr=False)
    transport: httpx.BaseTransport | None = field(default=None, repr=False)

    def client(self) -> httpx.Client:
        headers = {"Authorization": f"Bearer {self.token}"} if self.token else {}
        return httpx.Client(base_url=self.base_url, headers=headers, timeout=self.timeout,
                            follow_redirects=False, transport=self.transport)

    def clean(self, text: str) -> str:
        return sanitize(text, [self.token])

    def request(self, client: httpx.Client, method: str, path: str, *, allow: frozenset[int] = frozenset(),
                retry_statuses: frozenset[int] = RETRY_STATUSES, idempotent: bool = True,
                **kwargs: Any) -> httpx.Response:
        """Send one request and return the response if it is `2xx` or in `allow`.

        Retries `retry_statuses` (and, for idempotent requests, connection errors)
        at most `max_retries` times.

        Raises:
            HTTPFailure: A redirect, an auth error, any other status outside `2xx`
                and `allow`, or a connection error that outlived the retries.
        """
        for attempt in range(self.max_retries + 1):
            try:
                response = client.request(method, path, **kwargs)
            except httpx.TransportError as exc:
                if not idempotent or attempt == self.max_retries:
                    raise HTTPFailure(f"{self.name} {method} {path} failed: {self.clean(str(exc))}") from None
                self.sleep(1.0)
                continue
            if response.status_code not in retry_statuses or attempt == self.max_retries:
                break
            self.sleep(retry_after(response))
        status = response.status_code
        if status in allow or 200 <= status < 300:
            return response
        if 300 <= status < 400:
            location = self.clean(response.headers.get("location", "(none)"))
            raise HTTPFailure(f"{self.name} {method} {path} answered with a redirect ({status}, Location: "
                              f"{location}); redirects are not followed, so the token is never sent there. "
                              f"Point the URL at the final address instead.")
        if status in (401, 403):
            hint = f"; set {self.token_env} to a token with the {self.role_hint}" if self.token_env else ""
            raise HTTPFailure(f"{self.name} refused {method} {path} ({status}){hint}")
        raise HTTPFailure(f"{self.name} {method} {path} failed ({status}): {self.clean(response.text)}")

    def json(self, client: httpx.Client, method: str, path: str, **kwargs: Any) -> Any:
        """`request`, then decode the body as JSON."""
        response = self.request(client, method, path, **kwargs)
        try:
            return response.json()
        except ValueError:
            raise HTTPFailure(f"{self.name} {method} {path} did not return JSON: "
                              f"{self.clean(response.text)}") from None
