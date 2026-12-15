"""Fixed-endpoint OAuth client credentials for a single MCP transport."""

import os
import re
import threading
from dataclasses import asdict, dataclass
from time import monotonic
from urllib.parse import quote_plus

import httpx

from .errors import ValidationError
from .http_tools import _configuration
from .tool_json import decode_output
from .tool_sources import ToolSourceError

_TOKEN = re.compile(r"[a-zA-Z0-9._~+/-]+=*")
_SCOPE = re.compile(r"[\x21\x23-\x5b\x5d-\x7e]+(?: [\x21\x23-\x5b\x5d-\x7e]+)*")
_MAX_TOKEN_RESPONSE = 65536


def require_https(url):
    if not url.startswith("https://") or "?" in url or "#" in url:
        raise ValidationError("MCP OAuth requires a fixed HTTPS endpoint")


def _credential(value, limit):
    return (
        type(value) is str
        and 1 <= len(value) <= limit
        and bool(value.strip())
        and all(32 <= ord(char) <= 126 for char in value)
    )


@dataclass(frozen=True)
class MCPClientCredentials:
    """Non-secret configuration of a preregistered machine OAuth client."""

    token_url: str
    client_id: str
    client_secret_env: str
    scope: str | None = None

    def __post_init__(self):
        _configuration(self.token_url, "oauth-client-credentials", None, 1, 1, 1)
        require_https(self.token_url)
        if not _credential(self.client_id, 512):
            raise ValidationError("MCP OAuth requires a valid client identifier")
        name = self.client_secret_env
        if type(name) is not str or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,127}", name):
            raise ValidationError("MCP OAuth secret must reference an environment variable")
        if self.scope is not None and (
            type(self.scope) is not str
            or len(self.scope) > 2048
            or not _SCOPE.fullmatch(self.scope)
        ):
            raise ValidationError("Invalid MCP OAuth scope")

    @property
    def identity(self):
        return {"kind": "oauth-client-credentials", "version": "1", **asdict(self)}


def _check(deadline, stopped):
    if stopped.is_set() or monotonic() >= deadline:
        raise ToolSourceError("MCP OAuth operation stopped or timed out")


class MCPTokenCache:
    """Keep an optional expiring bearer token in this transport's memory."""

    def __init__(self, credentials, resource):
        self._credentials, self._resource = credentials, resource
        self._condition = threading.Condition()
        self._fetching = False
        self._token, self._until = None, 0

    def invalidate(self, token):
        with self._condition:
            if token == self._token:
                self._token, self._until = None, 0

    def clear(self):
        with self._condition:
            self._token, self._until = None, 0

    def get(self, deadline, stopped):
        with self._condition:
            _check(deadline, stopped)
            while self._fetching:
                self._condition.wait(min(0.05, max(0, deadline - monotonic())))
                _check(deadline, stopped)
            if self._token is not None and monotonic() < self._until:
                return self._token
            self._fetching = True
        try:
            token, until = self._fetch(deadline, stopped)
            with self._condition:
                if until is not None:
                    self._token, self._until = token, until
            return token
        finally:
            with self._condition:
                self._fetching = False
                self._condition.notify_all()

    def _fetch(self, deadline, stopped):
        _check(deadline, stopped)
        settings = self._credentials
        secret = os.environ.get(settings.client_secret_env)
        if not _credential(secret, 8192):
            raise ToolSourceError("MCP OAuth client secret is unavailable")
        form = {"grant_type": "client_credentials", "resource": self._resource}
        if settings.scope is not None:
            form["scope"] = settings.scope
        started = monotonic()
        try:
            with (
                httpx.Client(
                    timeout=max(0, deadline - started), trust_env=False, follow_redirects=False
                ) as client,
                client.stream(
                    "POST",
                    settings.token_url,
                    data=form,
                    auth=httpx.BasicAuth(quote_plus(settings.client_id), quote_plus(secret)),
                    headers={"Accept": "application/json", "Accept-Encoding": "identity"},
                ) as response,
            ):
                if response.status_code != 200:
                    raise ToolSourceError("MCP OAuth token request was rejected")
                if (
                    response.headers.get("Content-Encoding", "identity").lower() != "identity"
                    or response.headers.get("Content-Type", "").split(";", 1)[0].strip().lower()
                    != "application/json"
                ):
                    raise ToolSourceError("MCP OAuth token response requires uncompressed JSON")
                body = bytearray()
                for chunk in response.iter_raw():
                    _check(deadline, stopped)
                    if len(body) + len(chunk) > _MAX_TOKEN_RESPONSE:
                        raise ToolSourceError("MCP OAuth token response exceeded its byte limit")
                    body.extend(chunk)
                token, until = self._parse(body, started)
        except (httpx.HTTPError, httpx.InvalidURL, OSError, ValueError, RecursionError):
            raise ToolSourceError("MCP OAuth token transport or response failed") from None
        _check(deadline, stopped)
        return token, until

    def _parse(self, data, started):
        value = decode_output(data)
        token = value.get("access_token") if type(value) is dict else None
        mode = value.get("token_type") if type(value) is dict else None
        if (
            type(token) is not str
            or not 1 <= len(token) <= 8192
            or not _TOKEN.fullmatch(token)
            or type(mode) is not str
            or mode.lower() != "bearer"
        ):
            raise ToolSourceError("MCP OAuth response requires a valid bearer token")
        if "expires_in" not in value:
            return token, None
        expires = value["expires_in"]
        if type(expires) is not int or expires <= 0:
            raise ToolSourceError("MCP OAuth expiry requires positive seconds")
        duration = min(expires, 3600)
        until = started + duration - min(5, duration / 10)
        if monotonic() >= until:
            raise ToolSourceError("MCP OAuth token expired during acquisition")
        return token, until
