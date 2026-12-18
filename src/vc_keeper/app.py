from __future__ import annotations

import asyncio
import logging
import os
import random
import re
import signal
import sys
from dataclasses import dataclass
from typing import Any

import aiohttp
import discord
from curl_cffi.curl import CurlError
from discord.utils import MISSING
from discord.voice_state import ConnectionFlowState, VoiceConnectionState

from vc_keeper.spotify import SpotifyPresence

log = logging.getLogger("vc_keeper")

EXIT_OK = 0
EXIT_CRASH = 1
EXIT_CONFIG = 78

HEALTH_CHECK_EVERY_S = 60.0
LIBRARY_RECONNECT_GRACE_S = 30.0
MAX_BACKOFF_S = 60.0
JOIN_TIMEOUT_S = 120.0
SNOWFLAKE = re.compile(r"^\d{16,22}$")

KEPT_EVENTS = frozenset(
    {
        "READY",
        "READY_SUPPLEMENTAL",
        "RESUMED",
        "GUILD_CREATE",
        "SESSIONS_REPLACE",
        "VOICE_STATE_UPDATE",
        "VOICE_SERVER_UPDATE",
    }
)
UNUSED_READY_KEYS = (
    "experiments",
    "guild_experiments",
    "guild_join_requests",
    "pending_payments",
    "private_channels",
    "read_state",
    "relationships",
    "user_guild_settings",
)


# --------------------------------------------------------------------------- config


class ConfigError(Exception):
    pass


@dataclass(frozen=True, slots=True)
class Config:
    token: str
    guild_id: int
    channel_id: int
    self_deaf: bool
    spotify_presence: bool
    cooldown_min_s: float
    cooldown_max_s: float
    log_level: str

    @classmethod
    def from_env(cls) -> Config:
        problems: list[str] = []

        token = os.environ.get("DISCORD_TOKEN", "").strip()
        if not token:
            problems.append("DISCORD_TOKEN is missing")

        def snowflake(name: str) -> int:
            raw = os.environ.get(name, "").strip()
            if not SNOWFLAKE.fullmatch(raw):
                problems.append(f"{name} must be a Discord ID (16-22 digits)")
                return 0
            return int(raw)

        def seconds(name: str, default: float) -> float:
            raw = os.environ.get(name, "").strip()
            if not raw:
                return default
            try:
                value = float(raw)
            except ValueError:
                problems.append(f"{name} must be a number of seconds")
                return default
            if value < 0:
                problems.append(f"{name} can't be negative")
            return value

        guild_id = snowflake("DISCORD_GUILD_ID")
        channel_id = snowflake("DISCORD_CHANNEL_ID")
        cooldown_min = seconds("REJOIN_COOLDOWN_MIN", 3)
        cooldown_max = seconds("REJOIN_COOLDOWN_MAX", 10)
        if cooldown_max < cooldown_min:
            problems.append("REJOIN_COOLDOWN_MAX must be >= REJOIN_COOLDOWN_MIN")

        self_deaf = os.environ.get("SELF_DEAF", "false").strip().lower() in {"1", "true", "yes", "on"}
        spotify_presence = os.environ.get("SPOTIFY_PRESENCE", "true").strip().lower() in {
            "1",
            "true",
            "yes",
            "on",
        }
        log_level = os.environ.get("LOG_LEVEL", "INFO").strip().upper()
        if log_level not in {"DEBUG", "INFO", "WARNING", "ERROR"}:
            problems.append("LOG_LEVEL must be DEBUG, INFO, WARNING or ERROR")

        if problems:
            raise ConfigError("; ".join(problems))

        return cls(
            token,
            guild_id,
            channel_id,
            self_deaf,
            spotify_presence,
            cooldown_min,
            cooldown_max,
            log_level,
        )


# --------------------------------------------------------------------------- gateway stripping


def _strip_ready(data: dict[str, Any]) -> None:
    for key in UNUSED_READY_KEYS:
        data.pop(key, None)
    accounts = data.get("connected_accounts")
    if isinstance(accounts, list):
        data["connected_accounts"] = [a for a in accounts if a.get("type") == "spotify"]


def _strip_ready_supplemental(data: Any, extra: dict[str, Any], guild_id: int) -> None:
    guilds = data.get("guilds", [])
    index = next((i for i, guild in enumerate(guilds) if int(guild["id"]) == guild_id), len(guilds))
    presences = extra["merged_presences"]

    for container, key in (
        (data, "guilds"),
        (data, "merged_members"),
        (extra, "guilds"),
        (extra, "merged_members"),
        (presences, "guilds"),
    ):
        if key in container:
            container[key] = container[key][index : index + 1]

    presences["friends"] = []
    extra.pop("lazy_private_channels", None)


# --------------------------------------------------------------------------- client


class VcKeeper(discord.Client):
    def __init__(self, config: Config) -> None:
        super().__init__(
            afk=True,
            sync_presence=False,
            max_messages=None,
            guild_subscriptions=False,
            member_cache_flags=discord.MemberCacheFlags(joined=False),
        )
        self.config = config
        self._wake = asyncio.Event()
        self._kicked = False
        self._ready_seen = False
        self._supervisor: asyncio.Task[None] | None = None
        self._spotify: SpotifyPresence | None = SpotifyPresence(self) if config.spotify_presence else None
        self._spotify_task: asyncio.Task[None] | None = None
        self._last_vc: discord.VoiceClient | None = None
        self._shutdown: asyncio.Task[None] | None = None
        self._strip_gateway()

    def _strip_gateway(self) -> None:
        state = self._connection
        parsers = {event: state.parsers[event] for event in KEPT_EVENTS}
        parse_ready, parse_supplemental = parsers["READY"], parsers["READY_SUPPLEMENTAL"]

        def ready(data: dict[str, Any]) -> None:
            _strip_ready(data)
            parse_ready(data)

        def supplemental(extra: dict[str, Any]) -> None:
            _strip_ready_supplemental(state._ready_data, extra, self.config.guild_id)
            parse_supplemental(extra)

        state.parsers = parsers | {"READY": ready, "READY_SUPPLEMENTAL": supplemental}

    # ---- lifecycle --------------------------------------------------------

    async def headers_context(self) -> discord.HeadersContext:
        try:
            async with aiohttp.ClientSession() as session:
                return await discord.HeadersContext.desktop(session)
        except Exception as exc:
            log.warning("desktop headers unavailable (%s), falling back to web", exc)
            return await super().headers_context()

    async def setup_hook(self) -> None:
        self._supervisor = asyncio.create_task(self._supervise(), name="vc-keeper-supervisor")
        self._supervisor.add_done_callback(self._on_supervisor_done)
        if self._spotify is not None:
            self._spotify_task = asyncio.create_task(self._spotify.run(), name="vc-keeper-spotify")
            self._spotify_task.add_done_callback(self._on_spotify_done)

    def _on_supervisor_done(self, task: asyncio.Task[None]) -> None:
        if task.cancelled() or self.is_closed():
            return
        log.critical(
            "supervisor died unexpectedly, shutting down so systemd restarts us", exc_info=task.exception()
        )
        self.request_shutdown()

    def _on_spotify_done(self, task: asyncio.Task[None]) -> None:
        if task.cancelled() or self.is_closed():
            return
        exc = task.exception()
        if exc is not None:
            log.error("spotify presence task stopped unexpectedly", exc_info=exc)

    def request_shutdown(self) -> None:
        if self._spotify_task is not None and not self._spotify_task.done():
            self._spotify_task.cancel()
        if self._shutdown is None:
            self._shutdown = asyncio.get_running_loop().create_task(self.close())

    async def _teardown_vc(self, vc: discord.VoiceClient | None) -> None:
        if vc is None:
            return
        conn = vc._connection
        for task in (conn._runner, conn._connector):
            if task is not None and not task.done():
                task.cancel()
        try:
            await vc.disconnect(force=True)
        except Exception:
            pass

    async def on_ready(self) -> None:
        assert self.user is not None
        if self._ready_seen:
            log.warning("gateway session was replaced, reconnecting voice in-place")
            vc = self._voice_client()
            await self._teardown_vc(vc)
            if self._last_vc is not vc:
                await self._teardown_vc(self._last_vc)
            self._last_vc = None
            if self._spotify is not None:
                self._spotify.reset_presence()
            self._kicked = False
            self._wake.set()
            return
        self._ready_seen = True
        log.info("logged in as %s (%s)", self.user, self.user.id)
        self._wake.set()

    async def on_resumed(self) -> None:
        log.info("gateway session resumed")
        self._wake.set()

    async def on_session_create(self, session: discord.Session) -> None:
        if self._spotify is not None and not session.is_current() and not session.is_overall():
            self._spotify.notify_sessions_changed()

    async def on_session_update(self, before: discord.Session, after: discord.Session) -> None:
        if self._spotify is not None and not after.is_current() and not after.is_overall():
            self._spotify.notify_session_update(before, after)

    async def on_session_delete(self, session: discord.Session) -> None:
        if self._spotify is not None and not session.is_current() and not session.is_overall():
            self._spotify.notify_sessions_changed()

    async def on_voice_state_update(
        self, member: discord.Member | discord.User, before: discord.VoiceState, after: discord.VoiceState
    ) -> None:
        if self.user is None or member.id != self.user.id:
            return
        guild = getattr(after.channel or before.channel, "guild", None)
        if guild is not None and guild.id != self.config.guild_id:
            return

        now = after.channel.id if after.channel else None
        if now == self.config.channel_id:
            log.debug("voice state: in target channel")
            return

        where = f"moved to {now}" if now else "disconnected"
        log.warning("voice state changed: %s", where)
        self._kicked = True
        self._wake.set()

    # ---- the one loop that decides everything -------------------------------

    async def _supervise(self) -> None:
        await self.wait_until_ready()
        failures = 0

        while not self.is_closed():
            try:
                await asyncio.wait_for(self._wake.wait(), timeout=HEALTH_CHECK_EVERY_S)
            except TimeoutError:
                pass
            self._wake.clear()

            if self._in_target():
                failures = 0
                self._kicked = False
                continue

            if self._kicked:
                self._kicked = False
                delay = random.uniform(self.config.cooldown_min_s, self.config.cooldown_max_s)
                log.info("rejoining in %.0fs (cooldown)", delay)
                await asyncio.sleep(delay)
                if self._in_target():
                    continue

            try:
                async with asyncio.timeout(JOIN_TIMEOUT_S):
                    await self._ensure_joined()
                failures = 0
                log.info("in voice channel %s", self.config.channel_id)
            except (discord.ClientException, discord.HTTPException, TimeoutError, OSError) as exc:
                failures += 1
                delay = min(2.0**failures, MAX_BACKOFF_S) * random.uniform(0.8, 1.2)
                log.error(
                    "join attempt %d failed (%s: %s), retrying in %.0fs",
                    failures,
                    type(exc).__name__,
                    exc,
                    delay,
                )
                await asyncio.sleep(delay)
                self._wake.set()

    # ---- helpers --------------------------------------------------------------

    def _voice_client(self) -> discord.VoiceClient | None:
        guild = self.get_guild(self.config.guild_id)
        vc = guild.voice_client if guild else None
        return vc if isinstance(vc, discord.VoiceClient) else None

    def _in_target(self) -> bool:
        vc = self._voice_client()
        return (
            vc is not None and vc.is_connected() and getattr(vc.channel, "id", None) == self.config.channel_id
        )

    def _target_channel(self) -> discord.VoiceChannel | discord.StageChannel:
        guild = self.get_guild(self.config.guild_id)
        if guild is None:
            raise discord.ClientException(f"not in guild {self.config.guild_id} (check DISCORD_GUILD_ID)")
        channel = guild.get_channel(self.config.channel_id)
        if not isinstance(channel, discord.VoiceChannel | discord.StageChannel):
            raise discord.ClientException(f"{self.config.channel_id} isn't a voice/stage channel you can see")
        return channel

    async def _ensure_joined(self) -> None:
        channel = self._target_channel()
        vc = self._voice_client()

        if vc is not None:
            if getattr(vc.channel, "id", None) == channel.id:
                log.debug("voice client reconnecting on its own, giving it %.0fs", LIBRARY_RECONNECT_GRACE_S)
                loop = asyncio.get_running_loop()
                deadline = loop.time() + LIBRARY_RECONNECT_GRACE_S
                while loop.time() < deadline:
                    await asyncio.sleep(1)
                    if self._in_target():
                        return
                log.warning("library reconnect didn't finish, starting fresh")
                await self._teardown_vc(vc)
            elif vc.is_connected():
                log.info("moving back to target channel")
                await vc.move_to(channel)
                return
            else:
                await self._teardown_vc(vc)

        if self._last_vc is not None and self._last_vc is not vc:
            await self._teardown_vc(self._last_vc)

        self._last_vc = await channel.connect(
            self_mute=True,
            self_deaf=self.config.self_deaf,
            reconnect=True,
            timeout=20.0,
            cls=_ResumableVoiceClient,
        )


class _ResumableVoiceState(VoiceConnectionState):
    def __init__(self, voice_client: discord.VoiceClient, *, hook: Any = None) -> None:
        super().__init__(voice_client, hook=hook)
        self._awaiting_endpoint = False
        self._waiting_for_server = False

    async def _voice_disconnect(self) -> None:
        if self.guild is not None and self.guild.voice_client is not self.voice_client:
            self.state = ConnectionFlowState.disconnected
            self._expecting_disconnect = True
            return
        await super()._voice_disconnect()

    async def _connect_websocket(self, resume: bool) -> Any:
        ws = await super()._connect_websocket(resume)
        raw_poll = ws.poll_event

        async def poll_event() -> None:
            try:
                await raw_poll()
            except discord.ConnectionClosed as exc:
                if exc.code in (1001, 1006):
                    exc.code = 4015
                raise

        ws.poll_event = poll_event
        return ws

    async def _fresh_handshake(self) -> None:
        self.ip = MISSING
        if self.socket is not MISSING:
            self._pause_socket_reader()
            self.socket.close()
        self._create_socket()
        self.ws = await self._connect_websocket(False)
        await self._handshake_websocket()

    async def voice_server_update(self, data: Any) -> None:
        endpoint = data.get("endpoint")
        token = data.get("token")
        if token is None or endpoint is None:
            self._awaiting_endpoint = True
            await super().voice_server_update(data)
            return

        self._awaiting_endpoint = False
        if self._waiting_for_server:
            self.token = token
            self.server_id = int(data.get("guild_id") or data["channel_id"])
            self.endpoint = endpoint[6:] if endpoint.startswith("wss://") else endpoint
            self.state = ConnectionFlowState.got_voice_server_update
            return

        await super().voice_server_update(data)

    async def _inner_connect(
        self, reconnect: bool, self_deaf: bool, self_mute: bool, self_video: bool, resume: bool
    ) -> None:
        if (
            resume
            and self.endpoint is not MISSING
            and self.token is not MISSING
            and self.session_id is not MISSING
            and self.server_id is not MISSING
        ):
            previous_ws = self.ws
            self._waiting_for_server = True
            try:
                if not self._awaiting_endpoint:
                    resumed = False
                    prev_hook = self.hook

                    async def on_msg(ws: Any, msg: dict[str, Any]) -> None:
                        nonlocal resumed
                        if msg.get("op") == ws.RESUMED:
                            resumed = True
                        if prev_hook is not None:
                            await prev_hook(ws, msg)

                    self.hook = on_msg
                    try:
                        self.ws = await self._connect_websocket(True)
                        self.ws.secret_key = self.secret_key
                        while not resumed:
                            await self.ws.poll_event()
                        self.ws._hook = prev_hook or self.ws._hook
                        self.state = ConnectionFlowState.connected
                        return
                    except (discord.ConnectionClosed, CurlError, OSError):
                        if self.ws is not MISSING and self.ws is not previous_ws:
                            await self.ws.close()
                    finally:
                        self.hook = prev_hook

                    if (
                        self.state is not ConnectionFlowState.got_voice_server_update
                        and not self._awaiting_endpoint
                    ):
                        try:
                            await self._fresh_handshake()
                            return
                        except (discord.ConnectionClosed, CurlError, OSError):
                            if self.ws is not MISSING and self.ws is not previous_ws:
                                await self.ws.close()

                await self._wait_for_state(
                    ConnectionFlowState.got_voice_server_update,
                    ConnectionFlowState.disconnected,
                )
                if self.state is ConnectionFlowState.disconnected:
                    raise TimeoutError
                try:
                    await self._fresh_handshake()
                    return
                except (discord.ConnectionClosed, CurlError, OSError) as exc:
                    if self.ws is not MISSING and self.ws is not previous_ws:
                        await self.ws.close()
                    raise TimeoutError from exc
            finally:
                self._waiting_for_server = False
                if previous_ws is not MISSING and previous_ws is not self.ws:
                    await previous_ws.close()

        await super()._inner_connect(reconnect, self_deaf, self_mute, self_video, resume)

    async def _potential_reconnect(self) -> bool:
        try:
            await self._wait_for_state(
                ConnectionFlowState.got_voice_server_update,
                ConnectionFlowState.got_both_voice_updates,
                ConnectionFlowState.disconnected,
                timeout=15.0,
            )
        except TimeoutError:
            return False
        if self.state is ConnectionFlowState.disconnected:
            return False

        previous_ws = self.ws
        try:
            await self._fresh_handshake()
            return True
        except (discord.ConnectionClosed, CurlError, TimeoutError, OSError):
            if self.ws is not MISSING and self.ws is not previous_ws:
                await self.ws.close()
            return False
        finally:
            if previous_ws is not MISSING and previous_ws is not self.ws:
                await previous_ws.close()


class _ResumableVoiceClient(discord.VoiceClient):
    def create_connection_state(self) -> VoiceConnectionState:
        return _ResumableVoiceState(self)


# --------------------------------------------------------------------------- entrypoint


def _setup_logging(level: str) -> None:
    fmt = "%(levelname)-7s %(name)s: %(message)s"
    if "INVOCATION_ID" not in os.environ:
        fmt = "%(asctime)s " + fmt
    logging.basicConfig(level=level, format=fmt, stream=sys.stdout)
    logging.getLogger("discord").setLevel(level if level == "DEBUG" else "WARNING")
    logging.getLogger("discord.voice_state").setLevel(level if level == "DEBUG" else "INFO")


async def _run(config: Config) -> None:
    async with VcKeeper(config) as client:
        loop = asyncio.get_running_loop()

        def shutdown(sig: signal.Signals) -> None:
            log.info("got %s, leaving voice and logging out", sig.name)
            client.request_shutdown()

        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, shutdown, sig)
            except NotImplementedError:
                pass
        await client.start(config.token)


def main() -> None:
    try:
        config = Config.from_env()
    except ConfigError as exc:
        logging.basicConfig(format="%(levelname)s %(message)s")
        log.error("config error: %s", exc)
        sys.exit(EXIT_CONFIG)

    _setup_logging(config.log_level)
    log.info("starting vc-keeper (target %s in guild %s)", config.channel_id, config.guild_id)

    try:
        asyncio.run(_run(config))
    except KeyboardInterrupt:
        pass
    except discord.LoginFailure:
        log.error("discord rejected the token. not restarting (exit 78). get a fresh token and restart.")
        sys.exit(EXIT_CONFIG)
    except discord.ConnectionClosed as exc:
        if exc.code == 4004:
            log.error("gateway says the token is invalid (4004). not restarting (exit 78).")
            sys.exit(EXIT_CONFIG)
        log.error("gateway closed for good (code %s), exiting so systemd restarts us", exc.code)
        sys.exit(EXIT_CRASH)
    except Exception:
        log.exception("crashed")
        sys.exit(EXIT_CRASH)

    log.info("stopped")
    sys.exit(EXIT_OK)


if __name__ == "__main__":
    main()
