"""Durable A2A Task snapshot delivery for host-approved Webhooks."""

import asyncio
import ipaddress
import json
import re
from dataclasses import asdict, dataclass, field
from urllib.parse import urlsplit

import httpx

from .a2a_push_store import PostgresPushStore, SQLitePushStore
from .agent_run import _validate_authority_locator
from .agent_runtime import seconds
from .errors import AuthorizationDenied, IdempotencyConflict, NotFound, ValidationError
from .messaging import _integer, _text
from .types import Scope, canonical, digest

_CONFIG_ID = re.compile(r"[a-zA-Z0-9_-][a-zA-Z0-9._~-]{0,127}")
PUSH_METHODS = frozenset(
    {
        "CreateTaskPushNotificationConfig",
        "GetTaskPushNotificationConfig",
        "ListTaskPushNotificationConfigs",
        "DeleteTaskPushNotificationConfig",
    }
)
_TERMINAL = frozenset({"succeeded", "failed", "cancelled"})


def _config_id(value):
    if not isinstance(value, str) or not _CONFIG_ID.fullmatch(value):
        raise ValidationError("Invalid push notification configuration ID")
    return value


def _credential(value, label):
    if (
        not isinstance(value, str)
        or not 0 < len(value) <= 512
        or not all(33 <= ord(char) <= 126 for char in value)
    ):
        raise ValidationError(f"{label} must be bounded printable ASCII")
    return value


def _validate_target(url):
    try:
        if (
            not isinstance(url, str)
            or len(url) > 2048
            or not all(33 <= ord(char) <= 126 and char != "\\" for char in url)
            or "?" in url
            or "#" in url
        ):
            raise ValueError
        parsed = urlsplit(url)
        if str(httpx.URL(url)) != url:
            raise ValueError
        host = parsed.hostname
        if (
            parsed.scheme != "https"
            or not host
            or parsed.username is not None
            or parsed.password is not None
            or parsed.port == 0
            or host.rstrip(".").endswith((".localhost", ".local"))
        ):
            raise ValueError
        try:
            address = ipaddress.ip_address(host)
        except ValueError:
            if not re.fullmatch(r"[a-z0-9-]+(?:\.[a-z0-9-]+)+", host):
                raise ValueError from None
            if re.fullmatch(r"[0-9.]+", host):
                raise ValueError from None
        else:
            if not address.is_global:
                raise ValueError
    except (ValueError, httpx.InvalidURL):
        raise ValidationError("Push targets require an exact host-approved HTTPS URL") from None


@dataclass(frozen=True)
class _Config:
    id: str
    url: str
    token: str | None = field(repr=False)
    bearer: bool

    @property
    def identity(self):
        return digest(asdict(self))


@dataclass(frozen=True)
class _Delivery:
    payload: str
    revision: int
    terminal: bool
    event_sequence: int | None = None
    tree_cursor: str | None = None


def _uses_events(row):
    return row["event_cursor"] is not None or row["tree_cursor"] is not None


class A2APushNotifications:
    """Own one durable notification store and a bounded outbound HTTP client.

    Targets and optional outgoing Bearer tokens are supplied by the trusted host.
    The host owns the dispatch loop and closes it before releasing the store.
    """

    def __init__(
        self,
        path,
        *,
        targets,
        transport=None,
        max_configs=1000,
        poll_interval=0.25,
        request_timeout=5,
        delivery_mode="snapshots",
    ):
        self._configure(
            targets,
            max_configs=max_configs,
            poll_interval=poll_interval,
            request_timeout=request_timeout,
            delivery_mode=delivery_mode,
        )
        self._store = SQLitePushStore(path)
        try:
            self._client = self._http_client(transport)
        except BaseException:
            self._store.close()
            raise

    @classmethod
    async def connect_postgres(
        cls,
        dsn,
        *,
        targets,
        schema="public",
        transport=None,
        max_configs=1000,
        poll_interval=0.25,
        request_timeout=5,
        delivery_mode="snapshots",
    ):
        """Open an owned, session-affine PostgreSQL notification connection."""
        self = cls.__new__(cls)
        self._configure(
            targets,
            max_configs=max_configs,
            poll_interval=poll_interval,
            request_timeout=request_timeout,
            delivery_mode=delivery_mode,
        )
        self._store = await PostgresPushStore.connect(dsn, schema)
        try:
            self._client = self._http_client(transport)
        except BaseException:
            await self._store.aclose()
            raise
        return self

    def _http_client(self, transport):
        self._transport = (
            httpx.AsyncHTTPTransport(trust_env=False) if transport is None else transport
        )
        return httpx.AsyncClient(
            transport=self._transport,
            trust_env=False,
            follow_redirects=False,
            timeout=self._timeout,
        )

    def _configure(
        self,
        targets,
        *,
        max_configs=1000,
        poll_interval=0.25,
        request_timeout=5,
        delivery_mode="snapshots",
    ):
        if not isinstance(targets, dict) or not targets:
            raise ValidationError("Push targets require a Scope-to-endpoint mapping")
        self._targets = {}
        for scope, endpoints in targets.items():
            if not isinstance(scope, Scope) or not isinstance(endpoints, dict) or not endpoints:
                raise ValidationError("Push targets require configured endpoints for each Scope")
            copied = {}
            for url, credential in endpoints.items():
                _validate_target(url)
                copied[url] = (
                    None if credential is None else _credential(credential, "Bearer credential")
                )
            self._targets[scope] = copied
        _integer(max_configs, "Push configuration capacity", 1, 100000)
        if not seconds(poll_interval, "Push poll interval") or not seconds(
            request_timeout, "Push HTTP timeout"
        ):
            raise ValidationError("Push intervals must be positive")
        if delivery_mode not in ("snapshots", "transitions", "tree-transitions"):
            raise ValidationError("Invalid push delivery mode")
        self._transitions = delivery_mode == "transitions"
        self._tree_transitions = delivery_mode == "tree-transitions"
        self._max_configs = max_configs
        self._interval, self._timeout = poll_interval, request_timeout
        self._lock = asyncio.Lock()
        self._close_task = None
        self._transport_closed = self._closed = False

    def _open(self):
        if self._close_task is not None:
            raise ValidationError("Push notification store is closing or closed")

    def _target(self, scope, url):
        targets = self._targets.get(scope, {})
        if url not in targets:
            raise ValidationError("Push notification URL is outside the authorized target set")
        return targets[url]

    def prepare(self, scope, params, *, default_id=None):
        """Validate a configuration without creating a Task or making a network request."""
        if not isinstance(params, dict) or set(params) - {"id", "url", "token", "authentication"}:
            raise ValidationError("Invalid push notification configuration")
        url = params.get("url")
        _validate_target(url)
        credential = self._target(scope, url)
        token = params.get("token")
        if token is not None:
            _credential(token, "Notification token")
        authentication = params.get("authentication")
        if "authentication" in params and (
            not isinstance(authentication, dict)
            or set(authentication) != {"scheme"}
            or not isinstance(authentication["scheme"], str)
            or authentication["scheme"].lower() != "bearer"
            or credential is None
        ):
            raise ValidationError(
                "Push authentication requires a host-configured Bearer credential"
            )
        config_id = params.get("id", "")
        if config_id == "":
            config_id = default_id or "push-" + digest([url, token])[:32]
        return _Config(_config_id(config_id), url, token, authentication is not None)

    @staticmethod
    def _scope(scope):
        if not isinstance(scope, Scope):
            raise AuthorizationDenied("Push configuration requires a trusted Scope")
        return canonical(asdict(scope))

    @staticmethod
    def _wire(row):
        config = {"id": row["id"], "taskId": row["task"], "url": row["url"]}
        if row["bearer"]:
            config["authentication"] = {"scheme": "Bearer"}
        return config

    def require_event_source(self, controls, *, locator=None):
        if self._transitions or self._tree_transitions:
            if controls is None:
                raise ValidationError(
                    "Transition notifications require original Run event controls"
                )
            controls.require_event_controls()
        if self._tree_transitions:
            _validate_authority_locator(locator)
            controls.require_input_discovery()

    async def register(self, scope, task_id, config, *, controls=None, locator=None):
        _text(task_id, "Task identity")
        if not isinstance(config, _Config):
            raise ValidationError("Push registration requires a validated configuration")
        key = (self._scope(scope), task_id, config.id)
        async with self._lock:
            self._open()
            self._target(scope, config.url)
            async with self._store.claim(("registration",), wait=True):
                row = await self._store.get(key)
                if row is not None:
                    if row["deleted"]:
                        raise NotFound("Push notification configuration was deleted")
                    if row["identity"] != config.identity:
                        raise IdempotencyConflict("Push notification configuration changed")
                    return self._wire(row)
                total = await self._store.count()
                if total >= self._max_configs:
                    raise ValidationError("Push configuration capacity reached")
                self.require_event_source(controls, locator=locator)
                tree = None
                if self._tree_transitions:
                    from .a2a_tree_events import open_tree_subscription

                    if controls.scope != scope:
                        raise AuthorizationDenied("Push registration and Run tree Scope differ")
                    stream = await open_tree_subscription(
                        controls, task_id, locator=locator, limit=1
                    )
                    tree = canonical(stream.cursor.to_dict())
                # Older dispatchers leave the modes they cannot interpret parked.
                await self._store.insert(
                    key,
                    config,
                    done=self._transitions or self._tree_transitions,
                    event_cursor=0 if self._transitions else None,
                    tree_cursor=tree,
                )
                return self._wire(await self._store.get(key))

    async def request(self, engine, method, params, *, locator=None):
        if not isinstance(params, dict):
            raise ValidationError("Invalid push notification request")
        task_id = params.get("taskId")
        _text(task_id, "Task identity")
        scope = engine.scope
        await engine.status(task_id)
        engine.verify()
        if method == "CreateTaskPushNotificationConfig":
            return await self.register(
                scope,
                task_id,
                self.prepare(scope, {k: v for k, v in params.items() if k != "taskId"}),
                controls=engine,
                locator=locator,
            )
        pair = (self._scope(scope), task_id)
        async with self._lock:
            self._open()
            engine.verify()
            if method == "ListTaskPushNotificationConfigs":
                return await self._list(pair, params)
            if set(params) != {"taskId", "id"}:
                raise ValidationError("Invalid push notification request parameters")
            key = (*pair, _config_id(params["id"]))
            if method == "DeleteTaskPushNotificationConfig":
                async with self._store.claim(key, wait=True):
                    engine.verify()
                    await self._store.update(
                        key,
                        deleted=1,
                        token=None,
                        payload=None,
                        pending_event=None,
                        pending_tree_cursor=None,
                    )
                return {}
            row = await self._store.get(key)
            if row is None or row["deleted"]:
                raise NotFound("Push notification configuration not found")
            return self._wire(row)

    async def _list(self, pair, params):
        if set(params) - {"taskId", "pageSize", "pageToken"}:
            raise ValidationError("Invalid push notification page parameters")
        limit = params.get("pageSize", 50)
        _integer(limit, "Push configuration page size", 1, 100)
        after = params.get("pageToken", "")
        if after != "":
            _config_id(after)
        rows = await self._store.list(pair, after, limit + 1)
        return {
            "configs": [self._wire(row) for row in rows[:limit]],
            "nextPageToken": rows[limit - 1]["id"] if len(rows) > limit else "",
        }

    async def dispatch_once(self, app, *, limit=32):
        """Try one bounded round. Confirmed payloads advance only after an HTTP 2xx."""
        _integer(limit, "Push dispatch limit", 1, 100)
        return await self._dispatch_due(app, limit=limit)

    async def _dispatch_due(self, app, *, limit, stop_event=None):
        if getattr(app, "_task_push", None) is not self:
            raise ValidationError("Push dispatcher must belong to this A2A application")
        async with self._lock:
            self._open()
            rows = await self._store.due(limit)
        delivered = 0
        for candidate in rows:
            key = (candidate["scope"], candidate["task"], candidate["id"])
            async with self._lock:
                if stop_event is not None and stop_event.is_set():
                    break
                self._open()
                async with self._store.claim(key) as claimed:
                    if claimed:
                        row = await self._store.get(key, due=True)
                        if row is not None:
                            delivered += await self._dispatch(app, key, row)
        return delivered

    async def _task_payload(self, app, engine, snapshot):
        from . import a2a_v1

        task = await app._task_snapshot(engine, snapshot)
        task = await app._native_task(engine, task, 0, response_overhead=0)
        body = a2a_v1.stream_result(task, include_question=app._native_input_replies_enabled)
        payload = canonical(body)
        if len(payload.encode()) > app._max_response:
            payload = canonical(
                {
                    "statusUpdate": {
                        "taskId": task["id"],
                        "contextId": task["contextId"],
                        "status": {"state": body["task"]["status"]["state"]},
                    }
                }
            )
        if len(payload.encode()) > app._max_response:
            raise ValidationError("Push payload exceeds the response limit")
        return payload

    async def _context_id(self, app, engine, snapshot):
        if not app._task_contexts_enabled:
            return snapshot.run_id
        task = await app._task_snapshot(engine, snapshot)
        task = await app._native_task(engine, task, 0, response_overhead=0)
        return task["contextId"]

    @staticmethod
    def _transition_delivery(app, payload, revision, sequence, tree_cursor=None):
        payload = canonical(payload)
        if len(payload.encode()) > app._max_response:
            raise ValidationError("Push transition exceeds the response limit")
        return _Delivery(payload, revision, False, sequence, tree_cursor)

    async def _observe(self, app, row):
        from . import a2a_push_events

        scope = Scope(**json.loads(row["scope"]))
        credential = self._target(scope, row["url"])
        if row["bearer"] and credential is None:
            raise ValidationError("Required push authentication is unavailable")
        engine = app._engine(scope)
        snapshot = await engine.status(row["task"])
        revision = snapshot.state_revision
        tree = None
        locator = app._run_tree_authority_locator
        if row["tree_cursor"] is not None:
            from .run_tree_stream import RunTreeCursor

            tree = RunTreeCursor.from_dict(json.loads(row["tree_cursor"]))
            if tree.root.authority_locator != locator:
                raise AuthorizationDenied("Push Run tree belongs to another authority")
        if row["payload"] is not None:
            if tree is not None:
                from .a2a_tree_events import open_tree_subscription

                checkpoint = tree
                if row["pending_tree_cursor"] is not None:
                    checkpoint = RunTreeCursor.from_dict(json.loads(row["pending_tree_cursor"]))
                    if checkpoint.root != tree.root:
                        raise AuthorizationDenied("Pending push checkpoint belongs to another Run")
                await open_tree_subscription(
                    engine, row["task"], locator=locator, after=checkpoint, limit=1
                )
            if row["pending_revision"] > revision:
                raise ValidationError("Original Task revision moved backwards")
            return (
                engine,
                credential,
                _Delivery(
                    row["payload"],
                    row["pending_revision"],
                    row["terminal"],
                    row["pending_event"],
                    row["pending_tree_cursor"],
                ),
                None,
            )

        scanned = row["event_cursor"]
        if tree is not None:
            projected, cursor, exhausted, terminal = await a2a_push_events.next_tree_transition(
                engine, row["task"], locator=locator, after=tree
            )
            scanned = canonical(cursor.to_dict())
            if projected is not None:
                entry, event, state = projected
                context_id = await self._context_id(app, engine, snapshot)
                payload = a2a_push_events.tree_frame(entry, event, state, context_id)
                return (
                    engine,
                    credential,
                    self._transition_delivery(
                        app,
                        payload,
                        revision,
                        event.seq,
                        scanned,
                    ),
                    None,
                )
            if (
                not exhausted
                or snapshot.state in _TERMINAL
                and not terminal
                or (await engine.status(row["task"])).state_revision != revision
            ):
                return engine, credential, None, scanned
        elif scanned is not None:
            engine.require_event_controls()
            projected, scanned, exhausted = await a2a_push_events.next_transition(
                engine, row["task"], scanned
            )
            if projected is not None:
                event, state = projected
                context_id = await self._context_id(app, engine, snapshot)
                payload = a2a_push_events.frame(event, state, context_id)
                return (
                    engine,
                    credential,
                    self._transition_delivery(app, payload, revision, event.seq),
                    None,
                )
            if not exhausted or (await engine.status(row["task"])).state_revision != revision:
                return engine, credential, None, scanned
        if revision <= row["acknowledged"]:
            return engine, credential, None, scanned
        payload = await self._task_payload(app, engine, snapshot)
        return (
            engine,
            credential,
            _Delivery(
                payload,
                revision,
                snapshot.state in _TERMINAL,
            ),
            scanned,
        )

    async def _dispatch(self, app, key, row):
        deadline = asyncio.get_running_loop().time() + self._timeout
        try:
            async with asyncio.timeout_at(deadline):
                observed = await self._observe(app, row)
        except Exception:
            return await self._retry(key, row)
        engine, credential, delivery, scanned = observed
        cursors = {}
        if isinstance(scanned, int):
            cursors["event_cursor"] = scanned
        elif isinstance(scanned, str):
            cursors["tree_cursor"] = scanned
        if delivery is None:
            await self._store.update(key, delay=self._interval, attempts=0, **cursors)
            return 0

        if row["payload"] is None:
            await self._store.update(
                key,
                payload=delivery.payload,
                pending_revision=delivery.revision,
                terminal=int(delivery.terminal),
                pending_event=delivery.event_sequence,
                pending_tree_cursor=delivery.tree_cursor,
                **cursors,
            )
        else:
            await self._store.check()
        position = (
            {"eventSequence": delivery.event_sequence}
            if delivery.event_sequence is not None
            else delivery.revision
        )
        if delivery.tree_cursor is not None:
            position = {"treeCursor": delivery.tree_cursor}
        headers = {
            "content-type": "application/a2a+json",
            "idempotency-key": "relf-a2a-" + digest([*key, position, delivery.payload]),
        }
        if credential is not None:
            headers["authorization"] = "Bearer " + credential
        if row["token"] is not None:
            headers["x-a2a-notification-token"] = row["token"]
        try:
            async with asyncio.timeout_at(deadline):
                engine.verify()
                async with self._client.stream(
                    "POST", row["url"], content=delivery.payload.encode(), headers=headers
                ) as response:
                    acknowledged = 200 <= response.status_code < 300
        except Exception:
            return await self._retry(key, row)
        if not acknowledged:
            return await self._retry(key, row)

        event_mode = _uses_events(row)
        revision = row["acknowledged"] if delivery.event_sequence is not None else delivery.revision
        cursors = {}
        if row["event_cursor"] is not None and delivery.event_sequence is not None:
            cursors["event_cursor"] = delivery.event_sequence
        if delivery.tree_cursor is not None:
            cursors["tree_cursor"] = delivery.tree_cursor
        await self._store.update(
            key,
            acknowledged=revision,
            payload=None,
            pending_revision=None,
            attempts=0,
            done=int(event_mode or delivery.terminal),
            delay=self._interval,
            pending_event=None,
            event_done=int(event_mode and delivery.terminal),
            pending_tree_cursor=None,
            **cursors,
        )
        return 1

    async def _retry(self, key, row):
        # A broken authority or receiver must not strand unrelated Tasks.
        attempts = min(row["attempts"] + 1, 16)
        await self._store.update(
            key, delay=min(60, self._interval * 2**attempts), attempts=attempts
        )
        return 0

    async def run(self, app, *, stop_event):
        """Serve notifications until the host requests a stop."""
        if not isinstance(stop_event, asyncio.Event):
            raise ValidationError("Push dispatch requires a host stop event")
        while not stop_event.is_set():
            await self._dispatch_due(app, limit=32, stop_event=stop_event)
            try:
                async with asyncio.timeout(self._interval):
                    await stop_event.wait()
            except TimeoutError:
                pass

    async def __aenter__(self):
        self._open()
        return self

    async def __aexit__(self, *_):
        await self.aclose()

    async def aclose(self):
        if asyncio.current_task() is self._close_task:
            raise ValidationError("Push notification close cannot reenter itself")
        if self._closed:
            return
        if self._close_task is None or self._close_task.done():
            self._close_task = asyncio.create_task(self._finish())
            self._close_task.add_done_callback(
                lambda task: None if task.cancelled() else task.exception()
            )
        await asyncio.shield(self._close_task)

    async def _finish(self):
        async with self._lock:
            if not self._transport_closed:
                if self._client.is_closed:
                    # HTTPX marks the client closed before awaiting its transport.
                    await self._transport.aclose()
                else:
                    await self._client.aclose()
                self._transport_closed = True
            await self._store.aclose()
            self._closed = True
