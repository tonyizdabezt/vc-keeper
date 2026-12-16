from __future__ import annotations

import asyncio
import contextlib
import datetime
import json
import logging
import random
import re
import time
from typing import Any

import aiohttp
import discord

log = logging.getLogger("vc_keeper.spotify")

PLAYER_URL = "https://api.spotify.com/v1/me/player"
NOTIFY_URL = "https://api.spotify.com/v1/me/notifications/player"
DEALER_URL = "wss://dealer.spotify.com/"

TOKEN_TTL_S = 3000.0
DEALER_PING_S = 30.0
POLL_FALLBACK_S = 10.0
MAX_BACKOFF_S = 60.0
SEEK_TOLERANCE_MS = 3000
END_GRACE_S = 5.0


def _build_activity(
    user_id: int, state: dict[str, Any] | None
) -> tuple[discord.Spotify, tuple[str, int], int] | None:
    if not state or not state.get("is_playing"):
        return None
    item = state.get("item")
    if not item or state.get("currently_playing_type") != "track":
        return None

    track_id = item.get("id")
    if not track_id:
        return None

    progress_ms = int(state.get("progress_ms") or 0)
    duration_ms = int(item.get("duration_ms") or 0)
    now = datetime.datetime.now(datetime.UTC)
    start_time = now - datetime.timedelta(milliseconds=progress_ms)
    duration = datetime.timedelta(milliseconds=duration_ms)
    start_ms = int(start_time.timestamp() * 1000)
    end_ms = start_ms + duration_ms

    album = item.get("album") or {}
    images = album.get("images") or []
    cover: str | None = None
    if images:
        url = images[0].get("url", "")
        if "/image/" in url:
            cover = "spotify:" + url.rsplit("/image/", 1)[1]

    artists = item.get("artists") or []
    artist_names = [a["name"] for a in artists if a.get("name")]
    artist_ids = [a["id"] for a in artists if a.get("id")]
    context = state.get("context") or {}

    activity = discord.Spotify(
        title=item.get("name") or "",
        track_id=track_id,
        track_type=state.get("currently_playing_type") or "track",
        artists=artist_names,
        artist_ids=artist_ids or None,
        album=album.get("name"),
        album_id=album.get("id"),
        album_cover_url=cover,
        start_time=start_time,
        duration=duration,
        party_owner_id=user_id,
        context_uri=context.get("uri"),
    )
    return activity, (track_id, start_ms), end_ms


def _has_spotify(session: discord.Session) -> bool:
    return any(a.type is discord.ActivityType.listening and a.name == "Spotify" for a in session.activities)


class SpotifyPresence:
    def __init__(self, client: discord.Client) -> None:
        self._client = client
        self._token: str | None = None
        self._token_at: float = 0.0
        self._latest: tuple[discord.Spotify, tuple[str, int], int] | None = None
        self._published: tuple[str, int] | None = None
        self._end_at: float | None = None
        self._sync_lock = asyncio.Lock()
        self._session_changed = asyncio.Event()
        self._http: aiohttp.ClientSession | None = None

    def notify_sessions_changed(self) -> None:
        self._session_changed.set()

    def notify_session_update(self, before: discord.Session, after: discord.Session) -> None:
        if _has_spotify(before) != _has_spotify(after):
            self._session_changed.set()

    def reset_presence(self) -> None:
        self._published = None
        self._session_changed.set()

    def _other_client_active(self) -> bool:
        return any(
            not s.is_overall() and not s.is_current() and _has_spotify(s) for s in self._client.sessions
        )

    def _spotify_connection(self) -> discord.Connection | None:
        for conn in self._client.connections:
            if conn.type is discord.ConnectionType.spotify and not conn.revoked:
                return conn
        return None

    async def _ensure_token(self, conn: discord.Connection, *, force: bool = False) -> str:
        now = time.monotonic()
        if not force and self._token and (now - self._token_at) < TOKEN_TTL_S:
            return self._token
        self._token = await conn.fetch_access_token()
        self._token_at = now
        return self._token

    async def _fetch_player(
        self, session: aiohttp.ClientSession, conn: discord.Connection
    ) -> tuple[discord.Spotify, tuple[str, int], int] | None:
        assert self._client.user is not None
        for attempt in range(2):
            token = await self._ensure_token(conn, force=attempt > 0)
            headers = {"Authorization": f"Bearer {token}"}
            async with session.get(PLAYER_URL, headers=headers) as resp:
                if resp.status == 200:
                    return _build_activity(self._client.user.id, await resp.json())
                if resp.status == 204:
                    return None
                if resp.status == 401 and attempt == 0:
                    continue
                if resp.status == 429:
                    retry_after = float(resp.headers.get("Retry-After", "5"))
                    await asyncio.sleep(min(retry_after, MAX_BACKOFF_S))
                    return self._latest
                raise aiohttp.ClientResponseError(
                    resp.request_info, resp.history, status=resp.status, message=await resp.text()
                )
        return None

    async def _sync_presence(
        self, *, force_refresh: bool = False, conn: discord.Connection | None = None
    ) -> None:
        async with self._sync_lock:
            if self._client.is_closed() or self._client.user is None:
                return

            if self._other_client_active():
                self._latest = None
                if self._published is not None:
                    await self._client.change_presence(activity=None, afk=True, edit_settings=False)
                    self._published = None
                    self._end_at = None
                    log.debug("yielded spotify presence to active client")
                return

            if force_refresh and conn is not None and self._http is not None:
                try:
                    self._latest = await self._fetch_player(self._http, conn)
                except Exception as exc:
                    log.warning("spotify refresh failed (%s: %s)", type(exc).__name__, exc)

            built = self._latest
            if built is None:
                if self._published is not None:
                    await self._client.change_presence(activity=None, afk=True, edit_settings=False)
                    self._published = None
                    self._end_at = None
                    log.debug("cleared spotify presence")
                return

            activity, key, end_ms = built
            if self._published is not None:
                old_id, old_start = self._published
                if old_id == key[0] and abs(old_start - key[1]) <= SEEK_TOLERANCE_MS:
                    return

            await self._client.change_presence(activity=activity, afk=True, edit_settings=False)
            self._published = key
            remaining = (end_ms - int(time.time() * 1000)) / 1000.0
            self._end_at = time.monotonic() + max(remaining, 0.0) + END_GRACE_S
            log.info("spotify presence: %s - %s", activity.details, activity.state)

    async def _watch_sessions(self, conn: discord.Connection) -> None:
        while not self._client.is_closed():
            timeout: float | None = None
            if self._end_at is not None and not self._other_client_active():
                timeout = max(0.5, self._end_at - time.monotonic())
            try:
                await asyncio.wait_for(self._session_changed.wait(), timeout=timeout)
                self._session_changed.clear()
                await self._sync_presence(force_refresh=not self._other_client_active(), conn=conn)
            except TimeoutError:
                self._end_at = None
                await self._sync_presence(force_refresh=True, conn=conn)

    async def _dealer_ping(self, ws: aiohttp.ClientWebSocketResponse) -> None:
        while not ws.closed:
            await asyncio.sleep(DEALER_PING_S)
            if ws.closed:
                return
            await ws.send_json({"type": "ping"})

    async def _run_dealer(self, session: aiohttp.ClientSession, conn: discord.Connection) -> None:
        token = await self._ensure_token(conn)
        deadline = self._token_at + TOKEN_TTL_S
        headers = {"Authorization": f"Bearer {token}"}

        async with session.ws_connect(f"{DEALER_URL}?access_token={token}") as ws:
            ping_task = asyncio.create_task(self._dealer_ping(ws), name="spotify-dealer-ping")
            subscribed = False
            try:
                while not self._client.is_closed():
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        return
                    try:
                        msg = await asyncio.wait_for(ws.receive(), timeout=remaining)
                    except TimeoutError:
                        return
                    if msg.type != aiohttp.WSMsgType.TEXT:
                        if msg.type in (
                            aiohttp.WSMsgType.CLOSE,
                            aiohttp.WSMsgType.CLOSED,
                            aiohttp.WSMsgType.ERROR,
                        ):
                            return
                        continue

                    payload = json.loads(msg.data)
                    uri = payload.get("uri", "")
                    if not subscribed and uri.startswith("hm://pusher/v1/connections/"):
                        conn_id = (payload.get("headers") or {}).get("Spotify-Connection-Id")
                        if not conn_id:
                            raise RuntimeError("dealer hello missing connection id")
                        async with session.put(
                            f"{NOTIFY_URL}?connection_id={conn_id}", headers=headers
                        ) as resp:
                            if resp.status == 401:
                                self._token = None
                                return
                            if resp.status >= 400:
                                raise aiohttp.ClientResponseError(
                                    resp.request_info,
                                    resp.history,
                                    status=resp.status,
                                    message=await resp.text(),
                                )
                        subscribed = True
                        log.debug("subscribed to spotify dealer")
                        self._latest = await self._fetch_player(session, conn)
                        await self._sync_presence()
                    elif payload.get("type") == "message":
                        for outer in payload.get("payloads") or []:
                            if isinstance(outer, str):
                                try:
                                    outer = json.loads(outer)
                                except json.JSONDecodeError:
                                    continue
                            if not isinstance(outer, dict):
                                continue
                            for event in outer.get("events") or []:
                                if isinstance(event, dict) and event.get("type") == "PLAYER_STATE_CHANGED":
                                    if self._client.user is not None:
                                        self._latest = _build_activity(
                                            self._client.user.id, (event.get("event") or {}).get("state")
                                        )
                                    await self._sync_presence()
            finally:
                ping_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await ping_task

    async def _poll_once(self, session: aiohttp.ClientSession, conn: discord.Connection) -> None:
        self._latest = await self._fetch_player(session, conn)
        await self._sync_presence()

    async def run(self) -> None:
        await self._client.wait_until_ready()
        conn = self._spotify_connection()
        if conn is None or not conn.show_activity:
            log.info("no active spotify connection with show_activity enabled, skipping spotify presence")
            return

        log.info("spotify presence enabled for %s", conn.name)
        failures = 0
        async with aiohttp.ClientSession() as session:
            self._http = session
            watcher = asyncio.create_task(self._watch_sessions(conn), name="spotify-session-watcher")
            try:
                while not self._client.is_closed():
                    try:
                        await self._run_dealer(session, conn)
                        failures = 0
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        if isinstance(exc, aiohttp.WSServerHandshakeError) and exc.status == 401:
                            self._token = None
                        failures += 1
                        delay = min(2.0**failures, MAX_BACKOFF_S) * random.uniform(0.8, 1.2)
                        msg = re.sub(r"access_token=[^&'\s]+", "access_token=***", str(exc))
                        log.warning(
                            "spotify dealer error (%s: %s), retrying in %.0fs",
                            type(exc).__name__,
                            msg,
                            delay,
                        )
                        try:
                            await self._poll_once(session, conn)
                        except Exception:
                            pass
                        await asyncio.sleep(max(delay, POLL_FALLBACK_S))
            finally:
                self._http = None
                watcher.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await watcher
