"""AstrBot plugin: SDTBU dormitory air-conditioner control.

Per-private-chat isolation: every sender owns one CAS session, one
air-conditioner controller and one keep-alive schedule, keyed by
``platform:sender_id``. Group chats are refused outright, because a group
carries no per-student identity (``member_openid`` is group-scoped) and a QR
code posted to a group could be scanned by anyone.

All outbound requests of every user share one :class:`core.RequestGate`, so a
burst from N students becomes a spaced sequence instead of parallel hits on
the campus service.
"""

from __future__ import annotations

import asyncio
import hashlib
import math
import random
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import astrbot.api.message_components as Comp
from astrbot.api import AstrBotConfig, logger
from astrbot.api.event import AstrMessageEvent, MessageChain, filter
from astrbot.api.star import Context, Star

try:  # AstrBot >= 4.30 exposes it through the public API
    from astrbot.api.util import get_astrbot_data_path
except ImportError:  # AstrBot 4.29 keeps it in core.utils
    try:
        from astrbot.core.utils.astrbot_path import get_astrbot_data_path
    except ImportError:  # last resort: derive it from the plugin layout
        get_astrbot_data_path = None  # type: ignore[assignment]

try:  # imported as a package by AstrBot
    from .core import (
        DEFAULT_GLOBAL_MIN_GAP,
        DEFAULT_KEEPALIVE_INTERVAL,
        DEFAULT_THERMO_INTERVAL,
        MODE_COOL,
        MODE_HEAT,
        MODE_NAMES,
        SHARE_CODE_TTL,
        SHARE_MAX_PER_OWNER,
        SPEED_AUTO,
        SPEED_HIGH,
        SPEED_LOW,
        SPEED_MID,
        SPEED_NAMES,
        THERMO_TARGET_MAX,
        THERMO_TARGET_MIN,
        AcController,
        CasAuth,
        CommandRejected,
        ControlLog,
        LoginRequired,
        PrefStore,
        RequestGate,
        SdtbuError,
        Session,
        SessionStore,
        ShareError,
        ShareStore,
        Thermostat,
        ThermostatStore,
        format_log_entry,
        format_renewals,
        format_temp,
        render_qr_png,
        thermostat_desired_speed,
    )
except ImportError:  # imported as a top-level module by tooling
    from core import (  # type: ignore[no-redef]
        DEFAULT_GLOBAL_MIN_GAP,
        DEFAULT_KEEPALIVE_INTERVAL,
        DEFAULT_THERMO_INTERVAL,
        MODE_COOL,
        MODE_HEAT,
        MODE_NAMES,
        SHARE_CODE_TTL,
        SHARE_MAX_PER_OWNER,
        SPEED_AUTO,
        SPEED_HIGH,
        SPEED_LOW,
        SPEED_MID,
        SPEED_NAMES,
        THERMO_TARGET_MAX,
        THERMO_TARGET_MIN,
        AcController,
        CasAuth,
        CommandRejected,
        ControlLog,
        LoginRequired,
        PrefStore,
        RequestGate,
        SdtbuError,
        Session,
        SessionStore,
        ShareError,
        ShareStore,
        Thermostat,
        ThermostatStore,
        format_log_entry,
        format_renewals,
        format_temp,
        render_qr_png,
        thermostat_desired_speed,
    )

HELP_TEXT = """山东工商学院宿舍空调控制（仅私聊）

/sacc stats          查看室温、设定温度、运行状态与认证续约次数
/sacc h|m|l|a        风速：高速 / 中速 / 低速 / 自动
/sacc temp <温度>    设定温度，支持小数（超出 18–24 仍会下发，并回报实际生效值）
/sacc on|off         开启 / 关闭
/sacc mode cool|heat 制冷 / 制热
/sacc login          扫码登录（绑定你本人的账号，登录后每 5 分钟保活）
/sacc whoami         查看当前绑定的账号与保活状态
/sacc logout         解除本机保存的登录（共享账号则退出共享）
/sacc share ...      设备分享：让其他账号共用你的登录，无需重复扫码
/sacc log [条数]     查看最近的控制记录（含是哪个共享账号操作）
/sacc thermo <目标>  自动温控：室温≤目标切低速升温，>目标切自动（不关机）
/sacc thermo off     关闭自动温控
/sacc md on|off      切换回复格式：Markdown 排版 / 纯文本
/sacc help           显示本帮助

每个私聊对象互相独立：你只会看到、也只会控制自己宿舍的空调。
分享给其他账号：/sacc share invite 生成邀请码，对方私聊我发 /sacc share accept <码>。"""

HELP_TEXT_MD = """**山东工商学院宿舍空调控制（仅私聊）**

- `/sacc stats` 查看室温、设定温度、运行状态与认证续约次数
- `/sacc h|m|l|a` 风速：高速 / 中速 / 低速 / 自动
- `/sacc temp <温度>` 设定温度，支持小数（超出 18–24 仍会下发，并回报实际生效值）
- `/sacc on|off` 开启 / 关闭
- `/sacc mode cool|heat` 制冷 / 制热
- `/sacc login` 扫码登录（绑定你本人的账号，登录后每 5 分钟保活）
- `/sacc whoami` 查看当前绑定的账号与保活状态
- `/sacc logout` 解除本机保存的登录（共享账号则退出共享）
- `/sacc share ...` 设备分享：让其他账号共用你的登录，无需重复扫码
- `/sacc log [条数]` 查看最近的控制记录（含是哪个共享账号操作）
- `/sacc thermo <目标>` 自动温控：室温 ≤ 目标切低速升温，> 目标切自动（不关机）
- `/sacc thermo off` 关闭自动温控
- `/sacc md on|off` 切换回复格式：Markdown 排版 / 纯文本
- `/sacc help` 显示本帮助

每个私聊对象互相独立：你只会看到、也只会控制自己宿舍的空调。
分享给其他账号：发送 `/sacc share invite` 生成邀请码，对方私聊我发 `/sacc share accept <码>`。"""

GROUP_REFUSAL = (
    "空调控制只在私聊里使用：群里无法区分每个人的宿舍，"
    "请私聊我发送 /sacc help。"
)

SHARE_HELP_TEXT = """设备分享（仅私聊）

/sacc share invite          生成一次性邀请码（10 分钟有效）
/sacc share accept <邀请码>  在另一个账号的私聊里接受分享
/sacc share list            查看已共享的账号与有效邀请码
/sacc share revoke <编号>    撤销某个账号的共享

共享账号直接复用分享者的登录态，不额外扫码、不额外保活；
每次控制都会记入 /sacc log，并标明操作账号。"""

SHARE_HELP_TEXT_MD = """**设备分享（仅私聊）**

- `/sacc share invite` 生成一次性邀请码（10 分钟有效）
- `/sacc share accept <邀请码>` 在另一个账号的私聊里接受分享
- `/sacc share list` 查看已共享的账号与有效邀请码
- `/sacc share revoke <编号>` 撤销某个账号的共享

共享账号直接复用分享者的登录态，不额外扫码、不额外保活；
每次控制都会记入 `/sacc log`，并标明操作账号。"""

MODE_INPUTS = {
    "cool": MODE_COOL,
    "制冷": MODE_COOL,
    "heat": MODE_HEAT,
    "制热": MODE_HEAT,
}

SPEED_INPUTS = {
    "auto": SPEED_AUTO,
    "low": SPEED_LOW,
    "mid": SPEED_MID,
    "medium": SPEED_MID,
    "high": SPEED_HIGH,
}

MAX_LIVE_USERS = 64
SCHEDULER_TICK = 10.0
THERMO_TICK = 5.0
ALERT_AFTER_FAILURES = 3
MAX_BACKOFF = 1800.0
LOG_DEFAULT = 10
LOG_MAX = 50


def _fmt_time(ts: float) -> str:
    """Format a unix timestamp for user-facing output."""
    if ts <= 0:
        return "—"
    return time.strftime("%m-%d %H:%M:%S", time.localtime(ts))


@filter.command_group("sacc", alias={"空调"})
def sacc():
    """山东工商学院宿舍空调控制"""
    # The group itself carries no behavior: AstrBot renders the sub-command
    # tree when `/sacc` is sent without a sub-command.


# AstrBot assigns ``self.name`` only *after* the Star instance is constructed
# (``setattr(metadata.star_cls, "name", p_name)`` in StarManager), so ``__init__``
# must not read it. Keep the on-disk directory name here instead.
PLUGIN_DIR_NAME = "astrbot_plugin_sdtbu_ac_control_tools"


@dataclass
class UserContext:
    """Everything one private-chat partner owns."""

    key: str
    store: SessionStore
    auth: CasAuth
    ac: AcController
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    last_used: float = field(default_factory=time.time)


@dataclass
class Actor:
    """Who issued the current message, for logging and permission checks."""

    key: str
    digest: str
    alias: str
    label: str = "本人"
    shared: bool = False


# System identity used for thermostat-driven control-log entries.
THERMO_ACTOR = Actor(key="", digest="", alias="system", label="自动温控")


class _Style:
    """Small Markdown/plain switch used to render command replies."""

    def __init__(self, markdown: bool) -> None:
        self.markdown = bool(markdown)

    def bold(self, text: str) -> str:
        return f"**{text}**" if self.markdown else text

    def code(self, text: str) -> str:
        return f"`{text}`" if self.markdown else text

    def block(self, text: str) -> str:
        return f"```\n{text}\n```" if self.markdown else text


class SdtbuAcPlugin(Star):
    """SDTBU air-conditioner control plugin."""

    def __init__(self, context: Context, config: AstrBotConfig) -> None:
        super().__init__(context)
        self.config = config
        if get_astrbot_data_path is not None:
            data_root = Path(get_astrbot_data_path())
        else:
            # data/plugins/<plugin>/main.py -> data
            data_root = Path(__file__).resolve().parents[2]
        self._data_dir = data_root / "plugin_data" / PLUGIN_DIR_NAME
        self._users_dir = self._data_dir / "users"
        self._users_dir.mkdir(parents=True, exist_ok=True)
        self._logs_dir = self._data_dir / "logs"
        self._thermo_dir = self._data_dir / "thermostats"
        self._prefs_dir = self._data_dir / "prefs"
        self._shares = ShareStore(self._data_dir / "shares.json")
        self._migrate_legacy_session()

        self._device_no = str(self.config.get("device_no") or "").strip()
        self._markdown_default = self._flag(
            self.config.get("markdown_default"), True
        )
        self._interval = self._positive(
            self.config.get("keepalive_interval"), DEFAULT_KEEPALIVE_INTERVAL
        )
        self._stagger = self._positive(self.config.get("keepalive_stagger"), 3.0)
        self._command_gap = self._positive(self.config.get("command_interval"), 6.5)
        self._idle_ttl = self._positive(self.config.get("idle_ttl"), 1800.0)
        self._thermo_interval = max(
            10.0,
            self._positive(
                self.config.get("thermostat_interval"), DEFAULT_THERMO_INTERVAL
            ),
        )
        self._gate = RequestGate(
            self._positive(self.config.get("global_min_gap"), DEFAULT_GLOBAL_MIN_GAP)
        )

        self._live: dict[str, UserContext] = {}
        self._background: set[asyncio.Task[Any]] = set()
        self._keepalive_task: asyncio.Task[Any] | None = None
        self._thermo_task: asyncio.Task[Any] | None = None
        self._thermo_next: dict[str, float] = {}

    # ------------------------------------------------------------- lifecycle

    async def initialize(self) -> None:
        """Start the keep-alive and thermostat schedulers."""
        self._keepalive_task = asyncio.create_task(self._keepalive_loop())
        self._thermo_task = asyncio.create_task(self._thermostat_loop())
        logger.info(
            "[sdtbu-ac] keep-alive scheduler started, "
            f"interval={self._interval:.0f}s stagger={self._stagger:.1f}s "
            f"gate={self._gate.min_gap:.1f}s"
        )

    async def terminate(self) -> None:
        """Cancel background work and close every HTTP client."""
        for task in list(self._background):
            task.cancel()
        self._background.clear()
        if self._keepalive_task is not None:
            self._keepalive_task.cancel()
            self._keepalive_task = None
        if self._thermo_task is not None:
            self._thermo_task.cancel()
            self._thermo_task = None
        for ctx in list(self._live.values()):
            try:
                await ctx.auth.aclose()
            except Exception:  # noqa: BLE001 - best effort on shutdown
                pass
        self._live.clear()

    # ------------------------------------------------------------- internals

    @staticmethod
    def _positive(value: Any, default: float) -> float:
        """Coerce a config value to a strictly positive float."""
        try:
            parsed = float(value)
        except (TypeError, ValueError):
            return float(default)
        return parsed if parsed > 0 else float(default)

    @staticmethod
    def _flag(value: Any, default: bool) -> bool:
        """Coerce a config value to a boolean, keeping ``default`` on junk."""
        if isinstance(value, bool):
            return value
        if isinstance(value, (int, float)):
            return bool(value)
        if isinstance(value, str):
            lowered = value.strip().lower()
            if lowered in {"1", "true", "yes", "on", "开", "开启"}:
                return True
            if lowered in {"0", "false", "no", "off", "关", "关闭"}:
                return False
        return bool(default)

    def _pref_path(self, key: str) -> Path:
        """Per-sender display preference file."""
        return self._prefs_dir / f"{self._digest(key)}.json"

    def _markdown_enabled(self, event: AstrMessageEvent) -> bool:
        """Effective Markdown choice: per-sender override, else plugin default."""
        key = self._sender_key(event)
        if key:
            prefs = PrefStore(self._pref_path(key)).load()
            if prefs.markdown is not None:
                return prefs.markdown
        return self._markdown_default

    @staticmethod
    def _reply(event: AstrMessageEvent, text: str, markdown: bool) -> Any:
        """Build a text reply and mark it Markdown or plain for the platform."""
        result = event.plain_result(text)
        setter = getattr(result, "use_markdown", None)
        if callable(setter):
            setter(bool(markdown))
        return result

    def _migrate_legacy_session(self) -> None:
        """Move the pre-isolation shared session aside.

        The old layout kept one ``session.json`` for the whole bot, which is
        exactly the bug this version removes. Its owner cannot be recovered
        reliably, so it is archived instead of guessed at.
        """
        legacy = self._data_dir / "session.json"
        if not legacy.exists():
            return
        target = self._data_dir / f"session.json.legacy-{int(time.time())}"
        try:
            legacy.rename(target)
            logger.warning(
                "[sdtbu-ac] moved the shared legacy session to "
                f"{target.name}; every user must run /sacc login again"
            )
        except OSError as exc:
            logger.warning(f"[sdtbu-ac] could not archive legacy session: {exc!r}")

    @staticmethod
    def _digest(key: str) -> str:
        """Stable, non-reversible file name for one user key."""
        return hashlib.sha256(key.encode("utf-8")).hexdigest()[:16]

    @classmethod
    def _alias(cls, key: str) -> str:
        """Short non-reversible label, so logs never carry a raw sender ID."""
        return cls._digest(key)[:8]

    @staticmethod
    def _is_private(event: AstrMessageEvent) -> bool:
        """Whether this event is a one-to-one chat."""
        try:
            return bool(event.is_private_chat())
        except Exception:  # noqa: BLE001 - older cores lack the helper
            pass
        try:
            message_type = event.get_message_type()
        except Exception:  # noqa: BLE001
            return False
        return getattr(message_type, "name", "") == "FRIEND_MESSAGE"

    @staticmethod
    def _sender_key(event: AstrMessageEvent) -> str:
        """``platform:sender_id``, or an empty string when unidentifiable."""
        try:
            platform = str(event.get_platform_name() or "")
        except Exception:  # noqa: BLE001
            platform = ""
        try:
            sender = str(event.get_sender_id() or "")
        except Exception:  # noqa: BLE001
            sender = ""
        if not sender:
            return ""
        return f"{platform}:{sender}"

    def _state_path(self, key: str) -> Path:
        """Per-user session file."""
        return self._users_dir / f"{self._digest(key)}.json"

    def _build_ctx(self, key: str, path: Path | None = None) -> UserContext:
        """Create a fresh context for one key (no caching)."""
        store = SessionStore(path or self._state_path(key))
        auth = CasAuth(store, gate=self._gate)
        ac = AcController(
            auth,
            device_no=self._device_no,
            min_interval=self._command_gap,
        )
        return UserContext(key=key, store=store, auth=auth, ac=ac)

    def _ctx(self, key: str) -> UserContext:
        """Return the cached context of one key, creating it on first use."""
        ctx = self._live.get(key)
        now = time.time()
        if ctx is not None:
            ctx.last_used = now
            return ctx
        if len(self._live) >= MAX_LIVE_USERS:
            oldest = min(self._live.values(), key=lambda item: item.last_used)
            self._live.pop(oldest.key, None)
            self._spawn(oldest.auth.aclose())
        ctx = self._build_ctx(key)
        self._live[key] = ctx
        return ctx

    @staticmethod
    def _sender_name(event: AstrMessageEvent) -> str:
        """Best-effort display name of the sender, empty when unavailable."""
        try:
            return str(event.get_sender_name() or "").strip()[:24]
        except Exception:  # noqa: BLE001 - stub events may lack this helper
            return ""

    def _own_session(self, key: str) -> Session:
        """Load the session file this sender owns themselves."""
        return SessionStore(self._state_path(key)).load()

    def _guard(
        self, event: AstrMessageEvent
    ) -> tuple[UserContext | None, Actor | None, str]:
        """Reject group chats and unidentifiable senders, then resolve access.

        Resolution order: the sender's own login wins; otherwise an accepted
        share redirects to the owner's single session. A shared account never
        gets its own credentials or its own keep-alive schedule.

        Returns:
            ``(ctx, actor, error)``; ``ctx`` is ``None`` when ``error`` is set.
        """
        if not self._is_private(event):
            return None, None, GROUP_REFUSAL
        key = self._sender_key(event)
        if not key:
            return None, None, "无法识别你的身份（sender_id 为空），请私聊重试。"
        digest = self._digest(key)
        alias = self._alias(key)
        own = self._own_session(key)
        if own.has_credentials and own.owner:
            return (
                self._ctx(key),
                Actor(key=key, digest=digest, alias=alias, label="本人"),
                "",
            )
        link = self._shares.link_for(digest)
        if link is not None:
            owner_digest = str(link.get("owner") or "")
            owner_session = SessionStore(
                self._users_dir / f"{owner_digest}.json"
            ).load()
            if owner_session.owner and owner_session.has_credentials:
                self._shares.touch(digest)
                label = str(link.get("label") or "").strip() or alias
                return (
                    self._ctx(owner_session.owner),
                    Actor(
                        key=key,
                        digest=digest,
                        alias=alias,
                        label=label,
                        shared=True,
                    ),
                    "",
                )
            return (
                None,
                None,
                "你接受的共享已失效（分享者的登录已过期）。"
                "请让分享者重新 /sacc login 并再次分享，"
                "或发送 /sacc logout 退出共享后自行登录。",
            )
        return (
            self._ctx(key),
            Actor(key=key, digest=digest, alias=alias, label="本人"),
            "",
        )

    def _log_control(
        self,
        ctx: UserContext,
        actor: Actor,
        action: str,
        detail: str,
        ok: bool = True,
    ) -> None:
        """Append one line to the device owner's control history."""
        try:
            ControlLog(self._logs_dir / f"{self._digest(ctx.key)}.jsonl").append(
                actor=actor.alias,
                label=actor.label,
                action=action,
                detail=detail,
                ok=ok,
            )
        except Exception as exc:  # noqa: BLE001 - logging must not break control
            logger.warning(f"[sdtbu-ac] failed to write control log: {exc!r}")

    def _spawn(self, coro: Any) -> None:
        task = asyncio.create_task(coro)
        self._background.add(task)
        task.add_done_callback(self._background.discard)

    def _error_text(self, exc: Exception) -> str:
        """Map an exception to a user-facing message."""
        if isinstance(exc, LoginRequired):
            return "尚未登录或登录已过期，请发送 /sacc login 扫码登录。"
        if isinstance(exc, CommandRejected):
            return f"设备拒绝了指令：{exc}"
        if isinstance(exc, SdtbuError):
            return f"操作失败：{exc}"
        logger.error(f"[sdtbu-ac] unexpected error: {exc!r}")
        return f"操作失败：{exc}"

    def _shared_banner(
        self, ctx: UserContext, actor: Actor | None, markdown: bool = False
    ) -> str:
        """Prefix shown to a shared account, naming the label it shares under."""
        if actor is None or not actor.shared:
            return ""
        digest = self._digest(ctx.key)
        if markdown:
            return f"共享控制：{actor.label}（分享者槽位 `{digest}`）\n\n"
        return f"共享控制：{actor.label}（分享者槽位 {digest}）\n"

    async def _state_text(self, ctx: UserContext, markdown: bool = False) -> str:
        device = await ctx.ac.get_device()
        return AcController.describe(device, markdown=markdown)

    # ------------------------------------------------------------ keep-alive

    def _iter_sessions(self) -> list[tuple[str, Path, Session]]:
        """Load every persisted user session from disk."""
        found: list[tuple[str, Path, Session]] = []
        for path in sorted(self._users_dir.glob("*.json")):
            store = SessionStore(path)
            session = store.load()
            if not session.owner:
                logger.debug(f"[sdtbu-ac] skip unnamed session file {path.name}")
                continue
            found.append((session.owner, path, session))
        return found

    async def _keepalive_loop(self) -> None:
        """Refresh due sessions one by one, never in parallel."""
        while True:
            try:
                await asyncio.sleep(SCHEDULER_TICK)
                await self._keepalive_round()
                await self._reap_idle()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - keep the loop alive
                logger.warning(f"[sdtbu-ac] scheduler error: {exc!r}")

    async def _keepalive_round(self) -> None:
        """Refresh every session whose deadline has passed."""
        now = time.time()
        due: list[tuple[float, str, Path]] = []
        for owner, path, session in self._iter_sessions():
            if not session.has_credentials:
                continue
            deadline = session.next_keepalive_at or session.login_at
            if deadline <= 0:
                # Pre-existing session without a schedule: start one now.
                session.next_keepalive_at = now + self._interval
                SessionStore(path).save(session)
                continue
            if deadline <= now:
                due.append((deadline, owner, path))
        if not due:
            return
        due.sort()
        for _, owner, path in due:
            await self._keepalive_one(owner, path)
            await asyncio.sleep(self._stagger)

    async def _keepalive_one(self, owner: str, path: Path) -> None:
        """Refresh one user's token, backing off and alerting on failure."""
        cached = self._live.get(owner)
        ctx = cached or self._build_ctx(owner, path)
        try:
            async with ctx.lock:
                try:
                    await ctx.auth.ensure_token(force=True)
                except Exception as exc:  # noqa: BLE001 - recorded below
                    session = ctx.auth.session
                    session.failed_count = int(session.failed_count) + 1
                    wait = min(
                        self._interval * (2 ** min(session.failed_count - 1, 3)),
                        MAX_BACKOFF,
                    )
                    session.next_keepalive_at = time.time() + wait
                    ctx.store.save(session)
                    logger.warning(
                        "[sdtbu-ac] keep-alive failed for "
                        f"{self._alias(owner)} (x{session.failed_count}): {exc!r}; "
                        f"retry in {wait:.0f}s"
                    )
                    if session.failed_count == ALERT_AFTER_FAILURES:
                        await self._alert(
                            session.umo,
                            "空调控制的登录状态已连续 3 次保活失败，"
                            "多半是扫码登录过期了。请私聊发送 /sacc login 重新扫码。",
                        )
                    return
                session = ctx.auth.session
                session.failed_count = 0
                session.last_ok_at = time.time()
                session.keepalive_runs = int(session.keepalive_runs) + 1
                session.next_keepalive_at = (
                    session.last_ok_at + self._interval * random.uniform(0.95, 1.10)
                )
                ctx.store.save(session)
                logger.debug(f"[sdtbu-ac] keep-alive ok for {self._alias(owner)}")
        finally:
            if cached is None:
                try:
                    await ctx.auth.aclose()
                except Exception:  # noqa: BLE001
                    pass

    async def _alert(self, umo: str, text: str) -> None:
        """Push a proactive notice, tolerating platforms without support."""
        if not umo:
            return
        try:
            await self.context.send_message(umo, MessageChain().message(text))
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[sdtbu-ac] failed to push alert: {exc!r}")

    async def _reap_idle(self) -> None:
        """Close HTTP clients of contexts nobody touched recently."""
        now = time.time()
        for key, ctx in list(self._live.items()):
            if now - ctx.last_used < self._idle_ttl or ctx.lock.locked():
                continue
            self._live.pop(key, None)
            try:
                await ctx.auth.aclose()
            except Exception:  # noqa: BLE001
                pass

    # ------------------------------------------------------------ thermostat

    def _thermo_path(self, digest: str) -> Path:
        """Per-owner thermostat settings file."""
        return self._thermo_dir / f"{digest}.json"

    def _disable_thermostat(self, ctx: UserContext) -> bool:
        """Turn off automatic thermostat, returning whether it was enabled."""
        digest = self._digest(ctx.key)
        store = ThermostatStore(self._thermo_path(digest))
        state = store.load()
        if not state.enabled:
            return False
        state.enabled = False
        store.save(state)
        self._thermo_next.pop(digest, None)
        return True

    def _clear_thermostat(self, digest: str) -> bool:
        """Delete thermostat settings on logout; return whether it was enabled."""
        store = ThermostatStore(self._thermo_path(digest))
        was_enabled = store.load().enabled
        store.clear()
        self._thermo_next.pop(digest, None)
        return was_enabled

    async def _thermo_step(
        self,
        ctx: UserContext,
        digest: str,
        state: Thermostat,
        device: dict[str, Any],
    ) -> tuple[str, str]:
        """Apply the thermostat rule to one device snapshot.

        Only the fan speed is ever written. Power, mode and the device's own
        temperature setting are left alone, so the unit is never switched off.

        Returns:
            ``(outcome, error)``; ``error`` is empty on success or when paused.
        """
        fan = device.get("deviceFan") or {}
        if fan.get("fanStatus") != 1:
            return "已暂停：空调未开启", ""
        try:
            mode = int(fan.get("fanModel"))
        except (TypeError, ValueError):
            return "已暂停：模式读数不可用", ""
        if mode != MODE_HEAT:
            return "已暂停：当前不是制热模式", ""
        try:
            room = float(fan.get("currentTemp"))
        except (TypeError, ValueError):
            return "已暂停：室温读数不可用", ""
        if not math.isfinite(room):
            return "已暂停：室温读数不可用", ""
        desired = thermostat_desired_speed(room, state.target)
        try:
            current = int(fan.get("windSpeed"))
        except (TypeError, ValueError):
            current = -1
        if current == desired:
            return (
                f"室温 {format_temp(room)}°C，当前已是{SPEED_NAMES[desired]}，无需调整",
                "",
            )
        relation = "≤" if desired == SPEED_LOW else ">"
        label = "低速（升温）" if desired == SPEED_LOW else "自动（待机）"
        detail = (
            f"室温 {format_temp(room)}°C {relation} 目标 "
            f"{format_temp(state.target)}°C → {label}"
        )
        try:
            await ctx.ac.set_speed(desired)
        except Exception as exc:  # noqa: BLE001
            failed = f"{detail} 失败：{exc}"
            self._log_control(ctx, THERMO_ACTOR, "thermo", failed, ok=False)
            state.last_action = failed
            state.last_action_at = time.time()
            ThermostatStore(self._thermo_path(digest)).save(state)
            return "", self._error_text(exc)
        self._log_control(ctx, THERMO_ACTOR, "thermo", detail)
        state.last_action = detail
        state.last_action_at = time.time()
        ThermostatStore(self._thermo_path(digest)).save(state)
        return detail, ""

    async def _thermostat_one(self, owner: str, digest: str) -> None:
        """Read one owner's device and apply the thermostat rule."""
        state = ThermostatStore(self._thermo_path(digest)).load()
        if not state.enabled:
            return
        ctx = self._ctx(owner)
        try:
            device = await ctx.ac.get_device()
        except Exception as exc:  # noqa: BLE001
            self._thermo_next[digest] = time.time() + min(
                300.0, max(120.0, self._thermo_interval * 4)
            )
            logger.warning(
                f"[sdtbu-ac] thermostat read failed for {digest[:8]}: {exc!r}"
            )
            return
        outcome, error = await self._thermo_step(ctx, digest, state, device)
        if error:
            logger.warning(
                f"[sdtbu-ac] thermostat action failed for {digest[:8]}: {error}"
            )
        else:
            logger.debug(f"[sdtbu-ac] thermostat {digest[:8]}: {outcome}")

    async def _thermostat_round(self) -> None:
        """Check every enabled thermostat whose poll deadline has passed."""
        if not self._thermo_dir.exists():
            return
        now = time.time()
        due: list[tuple[float, str, str]] = []
        seen: set[str] = set()
        for path in sorted(self._thermo_dir.glob("*.json")):
            digest = path.stem
            seen.add(digest)
            state = ThermostatStore(path).load()
            if not state.enabled:
                self._thermo_next.pop(digest, None)
                continue
            session = SessionStore(self._users_dir / f"{digest}.json").load()
            if not session.owner or not session.has_credentials:
                continue
            next_at = self._thermo_next.get(digest)
            if next_at is None:
                # First sighting after startup: spread checks over a few seconds.
                self._thermo_next[digest] = now + random.uniform(
                    0.0, min(5.0, self._thermo_interval)
                )
                continue
            if next_at <= now:
                due.append((next_at, digest, session.owner))
        for stale in list(self._thermo_next):
            if stale not in seen:
                self._thermo_next.pop(stale, None)
        due.sort()
        for _, digest, owner in due:
            self._thermo_next[digest] = (
                time.time() + self._thermo_interval + random.uniform(0.0, 3.0)
            )
            await self._thermostat_one(owner, digest)

    async def _thermostat_loop(self) -> None:
        """Poll enabled thermostats serially; never in parallel."""
        while True:
            try:
                await asyncio.sleep(THERMO_TICK)
                await self._thermostat_round()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - keep the loop alive
                logger.warning(f"[sdtbu-ac] thermostat loop error: {exc!r}")

    async def _thermo_status_text(
        self,
        ctx: UserContext,
        digest: str,
        state: Thermostat,
        actor: Actor | None,
        markdown: bool = False,
    ) -> str:
        """Render the user-facing thermostat status block."""
        S = _Style(markdown)
        banner = self._shared_banner(ctx, actor, markdown)
        if not state.enabled:
            if markdown:
                return (
                    f"{banner}自动温控：未开启\n"
                    f"- 开启：{S.code('/sacc thermo <目标温度>')}"
                    f"（例如 {S.code('/sacc thermo ' + format_temp(state.target))}）\n"
                    f"- 关闭：{S.code('/sacc thermo off')}\n"
                    "- 规则：室温 ≤ 目标 → 低速升温；室温 > 目标 → 自动待机（不会关机）。"
                )
            return (
                f"{banner}自动温控：未开启\n"
                f"发送 /sacc thermo <目标温度> 开启（例如 /sacc thermo {format_temp(state.target)}），"
                "/sacc thermo off 关闭。\n"
                "规则：室温 ≤ 目标 → 低速升温；室温 > 目标 → 自动待机（不会关机）。"
            )
        lines = [
            f"{banner}自动温控：已开启（目标 {format_temp(state.target)}°C）",
            (
                "- 规则：室温 ≤ 目标 → 低速升温；室温 > 目标 → 自动待机（不会关机）"
                if markdown
                else "规则：室温 ≤ 目标 → 低速升温；室温 > 目标 → 自动待机（不会关机）"
            ),
        ]
        try:
            device = await ctx.ac.get_device()
        except Exception as exc:  # noqa: BLE001
            lines.append(f"当前状态读取失败：{self._error_text(exc)}")
        else:
            fan = device.get("deviceFan") or {}
            power = "已开启" if fan.get("fanStatus") == 1 else "已关闭"
            speed = SPEED_NAMES.get(fan.get("windSpeed"), "未知")
            mode = MODE_NAMES.get(int(fan.get("fanModel") or 0), "未知")
            room = format_temp(fan.get("currentTemp"))
            current = (
                f"当前：室温 **{room}°C** · 风速 {speed} · 模式 {mode} · 电源 {power}"
                if markdown
                else f"当前：室温 {room}°C · 风速 {speed} · 模式 {mode} · 电源 {power}"
            )
            lines.append(f"- {current}" if markdown else current)
            paused = ""
            if fan.get("fanStatus") != 1:
                paused = "已暂停（空调未开启，重新开启后自动继续）"
            elif int(fan.get("fanModel") or 0) != MODE_HEAT:
                paused = "已暂停（当前不是制热模式）"
            if paused:
                lines.append(f"- 状态：{paused}" if markdown else f"状态：{paused}")
        if state.last_action:
            action = f"最近动作：{_fmt_time(state.last_action_at)}  {state.last_action}"
            lines.append(f"- {action}" if markdown else action)
        next_at = self._thermo_next.get(digest)
        if next_at:
            line = f"下次检查：约 {_fmt_time(next_at)}"
            lines.append(f"- {line}" if markdown else line)
        interval = f"检查间隔：{self._thermo_interval:.0f} 秒"
        lines.append(f"- {interval}" if markdown else interval)
        return "\n".join(lines)

    # -------------------------------------------------------------- commands

    @sacc.command("help")
    async def cmd_help(self, event: AstrMessageEvent):
        """显示空调插件帮助"""
        if not self._is_private(event):
            yield event.plain_result(GROUP_REFUSAL)
            return
        md = self._markdown_enabled(event)
        yield self._reply(event, HELP_TEXT_MD if md else HELP_TEXT, md)

    @sacc.command("stats", alias={"status"})
    async def cmd_stats(self, event: AstrMessageEvent):
        """查看室温、设定温度与运行状态"""
        md = self._markdown_enabled(event)
        ctx, actor, err = self._guard(event)
        if ctx is None:
            yield self._reply(event, err, md)
            return
        try:
            text = await self._state_text(ctx, md)
        except Exception as exc:  # noqa: BLE001
            yield self._reply(event, self._error_text(exc), md)
            return
        prefix = self._shared_banner(ctx, actor, md)
        renewals = format_renewals(ctx.auth.session, md)
        sep = "\n\n" if md else "\n"
        yield self._reply(
            event, f"{prefix}{text}{sep}{renewals}", md
        )

    @sacc.command("h")
    async def cmd_speed_high(self, event: AstrMessageEvent):
        """风速调到高速"""
        result = await self._set_speed(event, SPEED_HIGH)
        yield result

    @sacc.command("m")
    async def cmd_speed_mid(self, event: AstrMessageEvent):
        """风速调到中速"""
        result = await self._set_speed(event, SPEED_MID)
        yield result

    @sacc.command("l")
    async def cmd_speed_low(self, event: AstrMessageEvent):
        """风速调到低速"""
        result = await self._set_speed(event, SPEED_LOW)
        yield result

    @sacc.command("a")
    async def cmd_speed_auto(self, event: AstrMessageEvent):
        """风速调到自动"""
        result = await self._set_speed(event, SPEED_AUTO)
        yield result

    async def _set_speed(self, event: AstrMessageEvent, speed: int) -> Any:
        """Apply one speed level and report the resulting state."""
        md = self._markdown_enabled(event)
        ctx, actor, err = self._guard(event)
        if ctx is None:
            return self._reply(event, err, md)
        detail = f"风速 → {SPEED_NAMES[speed]}"
        stopped = False
        try:
            await ctx.ac.set_speed(speed)
            self._log_control(ctx, actor, "speed", detail)
            stopped = self._disable_thermostat(ctx)
            state = await self._state_text(ctx, md)
        except Exception as exc:  # noqa: BLE001
            self._log_control(
                ctx, actor, "speed", f"{detail} 失败：{exc}", ok=False
            )
            return self._reply(event, self._error_text(exc), md)
        if md:
            head = f"已切换风速：**{SPEED_NAMES[speed]}**"
            notice = "\n\n**已关闭自动温控，手动风速优先**" if stopped else ""
        else:
            head = f"已切换风速：{SPEED_NAMES[speed]}"
            notice = "\n\n（已关闭自动温控，手动风速优先）" if stopped else ""
        return self._reply(event, f"{head}\n\n{state}{notice}", md)

    @sacc.command("temp")
    async def cmd_temp(self, event: AstrMessageEvent, value: float = 0.0):
        """设定温度

        Args:
            value(float): 目标温度，单位摄氏度
        """
        md = self._markdown_enabled(event)
        ctx, actor, err = self._guard(event)
        if ctx is None:
            yield self._reply(event, err, md)
            return
        if not value:
            yield self._reply(
                event,
                "请提供目标温度，例如："
                + ("`/sacc temp 24`" if md else "/sacc temp 24"),
                md,
            )
            return
        detail = f"设定温度 → {format_temp(value)}°C"
        try:
            applied, note = await ctx.ac.set_temperature(value)
            logged = f"设定温度 → {format_temp(applied)}°C"
            if note:
                logged += f"（{note}）"
            self._log_control(ctx, actor, "temp", logged)
            state = await self._state_text(ctx, md)
        except Exception as exc:  # noqa: BLE001
            self._log_control(
                ctx, actor, "temp", f"{detail} 失败：{exc}", ok=False
            )
            yield self._reply(event, self._error_text(exc), md)
            return
        if md:
            head = f"已设定温度：**{format_temp(applied)}°C**"
        else:
            head = f"已设定温度：{format_temp(applied)}°C"
        if note:
            head += f"\n{note}"
        yield self._reply(event, f"{head}\n\n{state}", md)

    @sacc.command("on")
    async def cmd_on(self, event: AstrMessageEvent):
        """开启空调"""
        md = self._markdown_enabled(event)
        ctx, actor, err = self._guard(event)
        if ctx is None:
            yield self._reply(event, err, md)
            return
        try:
            await ctx.ac.set_power(True)
            self._log_control(ctx, actor, "power", "电源 → 开启")
            state = await self._state_text(ctx, md)
        except Exception as exc:  # noqa: BLE001
            self._log_control(
                ctx, actor, "power", f"电源 → 开启 失败：{exc}", ok=False
            )
            yield self._reply(event, self._error_text(exc), md)
            return
        head = "**已开启空调**" if md else "已开启空调"
        yield self._reply(event, f"{head}\n\n{state}", md)

    @sacc.command("off")
    async def cmd_off(self, event: AstrMessageEvent):
        """关闭空调"""
        md = self._markdown_enabled(event)
        ctx, actor, err = self._guard(event)
        if ctx is None:
            yield self._reply(event, err, md)
            return
        try:
            await ctx.ac.set_power(False)
            self._log_control(ctx, actor, "power", "电源 → 关闭")
            state = await self._state_text(ctx, md)
        except Exception as exc:  # noqa: BLE001
            self._log_control(
                ctx, actor, "power", f"电源 → 关闭 失败：{exc}", ok=False
            )
            yield self._reply(event, self._error_text(exc), md)
            return
        head = "**已关闭空调**" if md else "已关闭空调"
        yield self._reply(event, f"{head}\n\n{state}", md)

    @sacc.command("mode")
    async def cmd_mode(self, event: AstrMessageEvent, mode: str = ""):
        """切换制冷或制热

        Args:
            mode(string): cool 或 heat
        """
        md = self._markdown_enabled(event)
        ctx, actor, err = self._guard(event)
        if ctx is None:
            yield self._reply(event, err, md)
            return
        key = mode.strip().lower()
        if not key:
            yield self._reply(
                event,
                "请选择模式，例如："
                + (
                    "`/sacc mode cool` 或 `/sacc mode heat`"
                    if md
                    else "/sacc mode cool 或 /sacc mode heat"
                ),
                md,
            )
            return
        if key not in MODE_INPUTS:
            yield self._reply(event, "模式仅支持 cool(制冷) 或 heat(制热)", md)
            return
        value = MODE_INPUTS[key]
        detail = f"模式 → {MODE_NAMES[value]}"
        try:
            await ctx.ac.set_mode(value)
            self._log_control(ctx, actor, "mode", detail)
            state = await self._state_text(ctx, md)
        except Exception as exc:  # noqa: BLE001
            self._log_control(
                ctx, actor, "mode", f"{detail} 失败：{exc}", ok=False
            )
            yield self._reply(event, self._error_text(exc), md)
            return
        if md:
            head = f"已切换模式：**{MODE_NAMES[value]}**"
        else:
            head = f"已切换模式：{MODE_NAMES[value]}"
        yield self._reply(event, f"{head}\n\n{state}", md)

    async def _prepare_qr_login(
        self, ctx: UserContext
    ) -> tuple[str, Path | None, str]:
        """Create a login QR image; returns ``(uid, path, problem)``."""
        async with ctx.lock:
            uid, content = ctx.auth.new_qr()
        qr_path = self._data_dir / f"login-qr-{self._digest(ctx.key)}.png"
        qr_path.unlink(missing_ok=True)
        try:
            render_qr_png(content, qr_path)
        except Exception as exc:  # noqa: BLE001
            return "", None, f"二维码生成失败：{exc}"
        return uid, qr_path, ""

    @sacc.command("login")
    async def cmd_login(self, event: AstrMessageEvent):
        """扫码登录空调系统"""
        md = self._markdown_enabled(event)
        ctx, actor, err = self._guard(event)
        if ctx is None:
            yield self._reply(event, err, md)
            return
        if actor is not None and actor.shared:
            yield self._reply(
                event,
                "你当前正在共享使用他人的设备，不能再登录自己的账号；"
                "如需切换，请先发送 /sacc logout 退出共享。",
                md,
            )
            return
        uid, qr_path, problem = await self._prepare_qr_login(ctx)
        if qr_path is None:
            yield self._reply(event, problem, md)
            return
        yield event.chain_result(
            [
                Comp.Plain("请用企业微信扫描二维码登录（120 秒内有效，只需扫一次）："),
                Comp.Image.fromFileSystem(str(qr_path)),
            ]
        )
        self._spawn(self._complete_login(ctx, uid, event.unified_msg_origin))

    async def _complete_login(self, ctx: UserContext, uid: str, umo: str) -> None:
        """Wait for the scan, then mint and persist a token for this user."""
        try:
            async with ctx.lock:
                await ctx.auth.wait_for_scan(uid)
                await ctx.auth.login_with_castgc()
                info = await ctx.auth.fetch_user_info()
                device_no = await ctx.ac.device_no()
                session = ctx.auth.session
                now = time.time()
                session.owner = ctx.key
                session.umo = umo
                session.login_at = now
                session.last_ok_at = now
                session.failed_count = 0
                session.next_keepalive_at = now + self._interval * random.uniform(
                    0.9, 1.1
                )
                ctx.store.save(session)
            text = (
                f"登录成功：{info.get('nickname')}（{info.get('username')}）\n"
                f"设备：{device_no}\n"
                f"会话已保存，之后每 {self._interval / 60:.0f} 分钟自动保活，"
                "后续指令无需重复扫码。"
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            text = self._error_text(exc)
        try:
            await self.context.send_message(umo, MessageChain().message(text))
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[sdtbu-ac] failed to push login result: {exc!r}")

    def _whoami_text(
        self,
        ctx: UserContext,
        actor: Actor | None,
        markdown: bool = False,
    ) -> str:
        """Render the account/keep-alive status block for both entry points."""
        S = _Style(markdown)
        session = ctx.auth.session
        if actor is not None and actor.shared:
            fields = [
                ("身份", f"{S.code(actor.key)}（共享账号）"),
                ("共享标签", f"{actor.label}（本地槽位 {S.code(actor.digest)}）"),
                ("分享者槽位", S.code(self._digest(ctx.key))),
                (
                    "学号",
                    f"{session.student_no or '—'}  {session.student_name or ''}".rstrip(),
                ),
                ("设备", session.device_no or self._device_no or "自动发现"),
                ("登录时间（分享者）", _fmt_time(session.login_at)),
                (
                    "最近一次保活成功",
                    f"{_fmt_time(session.last_ok_at)}（连续失败 {session.failed_count} 次）",
                ),
                ("下次保活", _fmt_time(session.next_keepalive_at)),
            ]
            lines = [f"{label}：{value}" for label, value in fields]
            if markdown:
                lines = [f"- {line}" for line in lines]
            lines.append("保活由分享者账号统一维护，本账号不额外扫码、不额外保活。")
            return "\n".join(lines)
        if not session.has_credentials:
            return (
                "当前还没有登录记录。发送 "
                f"{S.code('/sacc login')} 扫码绑定你自己的账号。"
            )
        shares = self._shares.links_for_owner(self._digest(ctx.key))
        share_note = f"已分享账号：{len(shares)} 个"
        if shares:
            share_note += (
                "（`/sacc share list` 查看）"
                if markdown
                else "（/sacc share list 查看）"
            )
        fields = [
            ("身份", S.code(ctx.key)),
            ("本地槽位", S.code(self._digest(ctx.key))),
            (
                "学号",
                f"{session.student_no or '—'}  {session.student_name or ''}".rstrip(),
            ),
            ("设备", session.device_no or self._device_no or "自动发现"),
            ("登录时间", _fmt_time(session.login_at)),
            (
                "最近一次保活成功",
                f"{_fmt_time(session.last_ok_at)}（连续失败 {session.failed_count} 次）",
            ),
            ("下次保活", _fmt_time(session.next_keepalive_at)),
        ]
        lines = [f"{label}：{value}" for label, value in fields]
        if markdown:
            lines = [f"- {line}" for line in lines]
        lines.append(share_note)
        return "\n".join(lines)

    @sacc.command("whoami")
    async def cmd_whoami(self, event: AstrMessageEvent):
        """查看当前绑定的账号与保活状态"""
        md = self._markdown_enabled(event)
        ctx, actor, err = self._guard(event)
        if ctx is None:
            yield self._reply(event, err, md)
            return
        yield self._reply(event, self._whoami_text(ctx, actor, md), md)

    def _logout_text(self, event: AstrMessageEvent, markdown: bool = False) -> str:
        """Shared logout command/tool body."""
        S = _Style(markdown)
        if not self._is_private(event):
            return GROUP_REFUSAL
        key = self._sender_key(event)
        if not key:
            return "无法识别你的身份（sender_id 为空），请私聊重试。"
        digest = self._digest(key)
        own = self._own_session(key)
        if own.has_credentials and own.owner:
            ctx = self._ctx(key)
            ctx.store.clear()
            ctx.auth.session = ctx.store.load()
            ctx.auth.client.cookies.clear()
            self._live.pop(ctx.key, None)
            removed, invites = self._shares.remove_all_for_owner(digest)
            thermo_was = self._clear_thermostat(digest)
            tail = ""
            if removed or invites:
                tail = f"同时撤销了 {removed} 个共享授权"
                if invites:
                    tail += f"，作废 {invites} 个未使用的邀请码"
                tail += "。"
            if thermo_was:
                tail += "自动温控已关闭。"
            return (
                "已解除你这个账号在本机的登录，其他用户不受影响。"
                f"{tail}下次控制前请重新 {S.code('/sacc login')}。"
            )
        if self._shares.link_for(digest) is not None:
            self._shares.revoke(digest)
            return "已退出共享，你将不再控制该设备；你自己的登录记录未受影响。"
        return (
            "当前没有登录记录，也没有接受共享。发送 "
            f"{S.code('/sacc login')} 扫码登录。"
        )

    @sacc.command("logout")
    async def cmd_logout(self, event: AstrMessageEvent):
        """解除本机保存的登录"""
        md = self._markdown_enabled(event)
        yield self._reply(event, self._logout_text(event, md), md)

    @sacc.command("share")
    async def cmd_share(
        self, event: AstrMessageEvent, sub: str = "", arg: str = ""
    ):
        """设备分享：邀请码 / 接受分享 / 查看 / 撤销

        Args:
            sub(string): invite / accept / list / revoke
            arg(string): accept 时为邀请码，revoke 时为编号
        """
        md = self._markdown_enabled(event)
        S = _Style(md)
        if not self._is_private(event):
            yield event.plain_result(GROUP_REFUSAL)
            return
        key = self._sender_key(event)
        if not key:
            yield event.plain_result("无法识别你的身份（sender_id 为空），请私聊重试。")
            return
        digest = self._digest(key)
        alias = self._alias(key)
        action = (sub or "").strip().lower()
        target = (arg or "").strip()
        own = self._own_session(key)
        has_own = bool(own.has_credentials and own.owner)
        if not action:
            yield self._reply(
                event, SHARE_HELP_TEXT_MD if md else SHARE_HELP_TEXT, md
            )
            return
        if action == "invite":
            if not has_own:
                yield self._reply(
                    event,
                    "请先发送 /sacc login 登录你自己的账号，再分享设备。",
                    md,
                )
                return
            try:
                code, expires = self._shares.create_invite(digest)
            except ShareError as exc:
                yield self._reply(event, str(exc), md)
                return
            minutes = int(SHARE_CODE_TTL // 60)
            if md:
                text = (
                    f"分享邀请码：**`{code}`**（{minutes} 分钟内有效，仅可使用一次）\n\n"
                    "请在对方的私聊中发送：\n"
                    f"{S.block('/sacc share accept ' + code)}\n\n"
                    "对方接受后将能查看并控制你的空调，"
                    "每次操作都会记入 `/sacc log`。\n"
                    f"到期时间：{_fmt_time(expires)}"
                )
            else:
                text = (
                    f"分享邀请码：{code}（{minutes} 分钟内有效，仅可使用一次）\n"
                    f"请在对方的私聊中发送：/sacc share accept {code}\n"
                    "对方接受后将能查看并控制你的空调，"
                    "每次操作都会记入 /sacc log。\n"
                    f"到期时间：{_fmt_time(expires)}"
                )
            yield self._reply(event, text, md)
            return
        if action == "accept":
            if has_own:
                yield self._reply(
                    event,
                    "你已登录自己的账号，无需接受分享；"
                    "如要改用他人的分享，请先发送 /sacc logout。",
                    md,
                )
                return
            if not target:
                yield self._reply(
                    event,
                    "请带上邀请码，例如："
                    + S.code("/sacc share accept ABC234"),
                    md,
                )
                return
            label = self._sender_name(event) or alias
            try:
                link = self._shares.redeem_invite(target, digest, label)
            except ShareError as exc:
                yield self._reply(event, str(exc), md)
                return
            owner_digest = str(link.get("owner") or "")
            owner_session = SessionStore(
                self._users_dir / f"{owner_digest}.json"
            ).load()
            if not (owner_session.owner and owner_session.has_credentials):
                self._shares.revoke(digest)
                yield self._reply(
                    event,
                    "分享者的登录已失效，请让其重新 /sacc login 后再生成邀请码。",
                    md,
                )
                return
            if md:
                text = (
                    f"已接受分享：标签「{link.get('label') or alias}」，"
                    f"分享者槽位 `{owner_digest}`\n\n"
                    "现在发送 `/sacc stats` 即可查看设备，控制指令与本人一致。\n"
                    "你的操作会记入分享者的控制日志；发送 `/sacc logout` 可退出共享。"
                )
            else:
                text = (
                    f"已接受分享：标签「{link.get('label') or alias}」，"
                    f"分享者槽位 {owner_digest}\n"
                    "现在发送 /sacc stats 即可查看设备，控制指令与本人一致。"
                    "你的操作会记入分享者的控制日志；发送 /sacc logout 可退出共享。"
                )
            yield self._reply(event, text, md)
            return
        if action == "list":
            if not has_own:
                if self._shares.link_for(digest) is not None:
                    link = self._shares.link_for(digest) or {}
                    yield self._reply(
                        event,
                        f"你当前正在共享使用他人设备（标签「{link.get('label') or alias}」，"
                        f"分享者槽位 {link.get('owner')}）。\n"
                        "只有分享者本人可以查看和撤销共享。",
                        md,
                    )
                    return
                yield self._reply(
                    event, "你还没有登录记录，也没有分享设备。", md
                )
                return
            links = self._shares.links_for_owner(digest)
            invites = self._shares.active_invites(digest)
            if not links and not invites:
                yield self._reply(
                    event,
                    "你还没有分享给任何账号。发送 "
                    + S.code("/sacc share invite")
                    + " 生成邀请码。",
                    md,
                )
                return
            lines: list[str] = []
            if links:
                lines.append(f"已分享账号（{len(links)}/{SHARE_MAX_PER_OWNER}）：")
                for index, (sharer, link) in enumerate(links, start=1):
                    label = str(link.get("label") or "") or sharer[:8]
                    used = float(link.get("last_used") or 0)
                    name = S.bold(label) if md else label
                    lines.append(
                        f"{index}. {name}（{sharer[:8]}）"
                        f" · 分享于 {_fmt_time(float(link.get('created_at') or 0))}"
                        f" · 最近使用 {_fmt_time(used) if used else '从未'}"
                    )
            if invites:
                if lines:
                    lines.append("")
                lines.append(f"未使用的邀请码（{len(invites)} 个）：")
                for code, invite in invites:
                    shown = S.code(code) if md else code
                    lines.append(
                        f"- {shown} · 到期 {_fmt_time(float(invite.get('expires_at') or 0))}"
                    )
            lines.append(
                "\n撤销共享：" + S.code("/sacc share revoke <编号>")
            )
            yield self._reply(event, "\n".join(lines), md)
            return
        if action == "revoke":
            if not has_own:
                yield self._reply(
                    event, "只有设备分享者本人可以撤销共享。", md
                )
                return
            if not target:
                yield self._reply(
                    event,
                    "请提供要撤销的编号，例如："
                    + S.code("/sacc share revoke 1"),
                    md,
                )
                return
            links = self._shares.links_for_owner(digest)
            if not links:
                yield self._reply(event, "你还没有分享给任何账号。", md)
                return
            chosen: tuple[str, dict[str, Any]] | None = None
            if target.isdigit():
                index = int(target)
                if 1 <= index <= len(links):
                    chosen = links[index - 1]
            else:
                for sharer, link in links:
                    label = str(link.get("label") or "")
                    if target in {sharer, sharer[:8]} or (label and target == label):
                        chosen = (sharer, link)
                        break
            if chosen is None:
                yield self._reply(
                    event,
                    "没有找到对应的共享账号，发送 /sacc share list 查看编号。",
                    md,
                )
                return
            sharer, link = chosen
            self._shares.revoke_owned(digest, sharer)
            label = str(link.get("label") or "") or sharer[:8]
            name = S.bold(label) if md else label
            yield self._reply(
                event,
                f"已撤销共享：{name}（{sharer[:8]}）。该账号将无法再控制这台设备。",
                md,
            )
            return
        yield self._reply(
            event, SHARE_HELP_TEXT_MD if md else SHARE_HELP_TEXT, md
        )

    @staticmethod
    def _parse_log_count(text: str) -> tuple[int | None, str]:
        """Parse the optional count argument shared by the log command and tool."""
        wanted = LOG_DEFAULT
        raw = (text or "").strip()
        if not raw:
            return wanted, ""
        try:
            wanted = int(raw)
        except ValueError:
            return None, "条数必须是数字，例如：/sacc log 20"
        if wanted <= 0:
            return None, "条数必须大于 0。"
        return min(wanted, LOG_MAX), ""

    def _log_text(
        self, ctx: UserContext, wanted: int, markdown: bool = False
    ) -> str:
        """Render the newest control-log entries for the owner's slot."""
        log = ControlLog(self._logs_dir / f"{self._digest(ctx.key)}.jsonl")
        entries = log.tail(wanted)
        if not entries:
            return "还没有控制记录。"
        lines = [f"最近 {len(entries)} 条控制记录（按时间顺序）："]
        for entry in entries:
            line = format_log_entry(entry)
            if markdown:
                head, sep, tail = line.partition("  ")
                line = f"- `{head}`  {tail}" if sep else f"- {line}"
            lines.append(line)
        return "\n".join(lines)

    @sacc.command("log")
    async def cmd_log(self, event: AstrMessageEvent, count: str = ""):
        """查看最近的控制记录

        Args:
            count(string): 要显示的条数，默认 10，最多 50
        """
        md = self._markdown_enabled(event)
        ctx, _actor, err = self._guard(event)
        if ctx is None:
            yield self._reply(event, err, md)
            return
        wanted, problem = self._parse_log_count(count)
        if wanted is None:
            yield self._reply(event, problem, md)
            return
        yield self._reply(event, self._log_text(ctx, wanted, md), md)

    @sacc.command("md", alias={"markdown", "格式"})
    async def cmd_md(self, event: AstrMessageEvent, arg: str = ""):
        """切换回复格式：Markdown 排版或纯文本

        Args:
            arg(string): on 开启 Markdown，off 改为纯文本，auto 恢复默认；留空查看当前设置
        """
        if not self._is_private(event):
            yield event.plain_result(GROUP_REFUSAL)
            return
        key = self._sender_key(event)
        if not key:
            yield event.plain_result("无法识别你的身份（sender_id 为空），请私聊重试。")
            return
        store = PrefStore(self._pref_path(key))
        raw = (arg or "").strip().lower()
        if not raw or raw in {"status", "状态"}:
            md = self._markdown_enabled(event)
            S = _Style(md)
            prefs = store.load()
            source = "个人设置" if prefs.markdown is not None else "默认设置"
            current = "Markdown 排版" if md else "纯文本"
            yield self._reply(
                event,
                f"当前回复格式：{current}（来源：{source}）\n"
                f"{S.code('/sacc md on')} 开启 Markdown 排版\n"
                f"{S.code('/sacc md off')} 关闭，改用纯文本\n"
                f"{S.code('/sacc md auto')} 恢复跟随默认设置",
                md,
            )
            return
        if raw in {"on", "md", "markdown", "开", "开启"}:
            store.set_markdown(True)
            yield self._reply(
                event,
                "已开启 Markdown 回复（列表、加粗与代码块；"
                "邀请指令会放进代码块，方便复制）。",
                True,
            )
            return
        if raw in {"off", "plain", "text", "关", "关闭"}:
            store.set_markdown(False)
            yield self._reply(
                event,
                "已关闭 Markdown 回复，改用纯文本。发送 /sacc md on 可重新开启。",
                False,
            )
            return
        if raw in {"auto", "reset", "default", "默认"}:
            store.clear()
            md = self._markdown_enabled(event)
            current = "Markdown 排版" if md else "纯文本"
            yield self._reply(
                event, f"已恢复跟随默认设置，当前回复格式：{current}。", md
            )
            return
        md = self._markdown_enabled(event)
        S = _Style(md)
        yield self._reply(
            event,
            "用法："
            + S.code("/sacc md on")
            + " / "
            + S.code("/sacc md off")
            + " / "
            + S.code("/sacc md auto"),
            md,
        )

    async def _thermo_text(
        self,
        ctx: UserContext,
        actor: Actor,
        arg: str,
        markdown: bool = False,
    ) -> str:
        """Shared thermo command/tool body: set target, off, or status."""
        S = _Style(markdown)
        digest = self._digest(ctx.key)
        store = ThermostatStore(self._thermo_path(digest))
        state = store.load()
        raw = (arg or "").strip()
        lowered = raw.lower()
        if lowered in {"off", "stop", "disable", "关", "关闭"}:
            if not state.enabled:
                return (
                    "自动温控当前未开启。发送 "
                    f"{S.code('/sacc thermo <目标温度>')} 开启。"
                )
            state.enabled = False
            store.save(state)
            self._thermo_next.pop(digest, None)
            return "已关闭自动温控，空调当前风速保持不变。"
        if not raw or lowered in {"status", "状态"}:
            return await self._thermo_status_text(
                ctx, digest, state, actor, markdown
            )
        try:
            target = round(float(raw), 1)
        except ValueError:
            return (
                "目标温度必须是数字，例如："
                f"{S.code('/sacc thermo 25.5')}；关闭用 "
                f"{S.code('/sacc thermo off')}"
            )
        if not math.isfinite(target) or not (
            THERMO_TARGET_MIN <= target <= THERMO_TARGET_MAX
        ):
            return (
                f"目标温度需在 {THERMO_TARGET_MIN:g}–{THERMO_TARGET_MAX:g}°C 之间，"
                f"例如 {S.code('/sacc thermo 25.5')}。"
            )
        try:
            device = await ctx.ac.get_device()
        except Exception as exc:  # noqa: BLE001
            return self._error_text(exc)
        fan = device.get("deviceFan") or {}
        if fan.get("fanStatus") != 1:
            return (
                "空调当前未开启。请先发送 "
                f"{S.code('/sacc on')} 开启空调，再设置自动温控。"
            )
        try:
            mode = int(fan.get("fanModel"))
        except (TypeError, ValueError):
            mode = -1
        if mode != MODE_HEAT:
            return (
                "当前不是制热模式。自动温控仅用于制热，"
                f"请先发送 {S.code('/sacc mode heat')} 再开启。"
            )
        state.enabled = True
        state.target = target
        store.save(state)
        self._thermo_next[digest] = (
            time.time() + self._thermo_interval + random.uniform(0.0, 3.0)
        )
        message, error = await self._thermo_step(ctx, digest, state, device)
        lines = [
            f"自动温控已开启：目标 {format_temp(target)}°C",
            (
                "- 规则：室温 ≤ 目标 → 低速升温；室温 > 目标 → 自动待机（不会关机）。"
                if markdown
                else "规则：室温 ≤ 目标 → 低速升温；室温 > 目标 → 自动待机（不会关机）。"
            ),
        ]
        if error:
            lines.append(
                f"- 首次调整失败：{error}" if markdown else f"首次调整失败：{error}"
            )
        elif message:
            lines.append(f"- 首次调整：{message}" if markdown else message)
        return "\n".join(lines)

    @sacc.command("thermo", alias={"温控"})
    async def cmd_thermo(self, event: AstrMessageEvent, arg: str = ""):
        """自动温控：室温过低切低速升温，超过目标切自动

        Args:
            arg(string): 目标温度（如 25.5）；off 关闭；留空查看状态
        """
        md = self._markdown_enabled(event)
        ctx, actor, err = self._guard(event)
        if ctx is None:
            yield self._reply(event, err, md)
            return
        text = await self._thermo_text(ctx, actor, arg, markdown=md)
        yield self._reply(event, text, md)

    # ------------------------------------------------------------- llm tools

    @filter.llm_tool(name="sdtbu_ac_status")
    async def tool_status(self, event: AstrMessageEvent):
        """查询山东工商学院宿舍空调的当前状态，包括室温、设定温度、风速、模式、开关、余额，以及保活与续约次数。返回纯文本。

        Returns:
            当前状态文本；未登录或不在私聊时返回提示。
        """
        ctx, actor, err = self._guard(event)
        if ctx is None:
            return err
        try:
            state = await self._state_text(ctx)
        except Exception as exc:  # noqa: BLE001
            return self._error_text(exc)
        banner = self._shared_banner(ctx, actor)
        renewals = format_renewals(ctx.auth.session)
        return f"{banner}{state}\n{renewals}"

    @filter.llm_tool(name="sdtbu_ac_control")
    async def tool_control(
        self,
        event: AstrMessageEvent,
        action: str = "",
        value: str = "",
    ):
        """控制山东工商学院宿舍空调，可调风速、设定温度、开关和模式。返回纯文本。

        Args:
            action(string): 操作类型，取值 speed（风速）、temp（设定温度）、power（开关）、mode（模式）。
            value(string): speed 取 auto/low/mid/high；temp 取摄氏度数字如 24 或 25.5（保留一位小数，超出 18–24 也会下发，返回值以设备回读为准）；power 取 on/off；mode 取 cool/heat。

        Returns:
            执行结果与最新状态文本。
        """
        ctx, actor, err = self._guard(event)
        if ctx is None:
            return err
        action_key = (action or "").strip().lower()
        value_key = (value or "").strip().lower()
        detail = ""
        try:
            if action_key == "speed":
                if value_key not in SPEED_INPUTS:
                    return "speed 的取值必须是 auto / low / mid / high"
                detail = f"风速 → {SPEED_NAMES[SPEED_INPUTS[value_key]]}"
                await ctx.ac.set_speed(SPEED_INPUTS[value_key])
                self._log_control(ctx, actor, "speed", detail)
                stopped = self._disable_thermostat(ctx)
                note = f"风速已设为 {SPEED_NAMES[SPEED_INPUTS[value_key]]}"
                if stopped:
                    note += "（已关闭自动温控，手动风速优先）"
            elif action_key == "temp":
                if not value_key:
                    return "temp 需要提供目标温度，例如 24"
                detail = f"设定温度 → {value_key}°C"
                applied, clamp_note = await ctx.ac.set_temperature(float(value_key))
                logged = f"设定温度 → {format_temp(applied)}°C"
                if clamp_note:
                    logged += f"（{clamp_note}）"
                self._log_control(ctx, actor, "temp", logged)
                note = f"设定温度已设为 {format_temp(applied)}°C"
                if clamp_note:
                    note += f"（{clamp_note}）"
            elif action_key == "power":
                if value_key not in {"on", "off"}:
                    return "power 的取值必须是 on 或 off"
                detail = f"电源 → {'开启' if value_key == 'on' else '关闭'}"
                await ctx.ac.set_power(value_key == "on")
                self._log_control(ctx, actor, "power", detail)
                note = f"空调已{'开启' if value_key == 'on' else '关闭'}"
            elif action_key == "mode":
                if value_key not in MODE_INPUTS:
                    return "mode 的取值必须是 cool 或 heat"
                detail = f"模式 → {MODE_NAMES[MODE_INPUTS[value_key]]}"
                await ctx.ac.set_mode(MODE_INPUTS[value_key])
                self._log_control(ctx, actor, "mode", detail)
                note = f"模式已设为 {MODE_NAMES[MODE_INPUTS[value_key]]}"
            else:
                return "action 必须是 speed / temp / power / mode 之一"
            state = await self._state_text(ctx)
            return f"{note}\n\n{state}"
        except Exception as exc:  # noqa: BLE001
            if detail:
                self._log_control(
                    ctx, actor, action_key, f"{detail} 失败：{exc}", ok=False
                )
            return self._error_text(exc)

    @filter.llm_tool(name="sdtbu_ac_log")
    async def tool_log(self, event: AstrMessageEvent, count: str = ""):
        """查看最近的空调控制记录，包括操作时间、操作账号（本人或共享账号标签）与结果。只读，不会改动设备。返回纯文本。

        Args:
            count(string): 要查看的最近记录条数，默认 10，最多 50。

        Returns:
            最近的控制记录文本；未登录或不在私聊时返回提示。
        """
        ctx, _actor, err = self._guard(event)
        if ctx is None:
            return err
        wanted, problem = self._parse_log_count(count)
        if wanted is None:
            return problem
        return self._log_text(ctx, wanted)

    @filter.llm_tool(name="sdtbu_ac_thermo")
    async def tool_thermo(self, event: AstrMessageEvent, value: str = ""):
        """开启、关闭或查看自动温控（冬季制热：室温 ≤ 目标切低速升温，室温 > 目标切自动待机，不会关机）。返回纯文本。

        Args:
            value(string): 目标室温，10–35 摄氏度，支持小数如 25.5；传 off 关闭；留空或 status 查看当前温控状态。

        Returns:
            执行结果或温控状态文本；未登录或不在私聊时返回提示。
        """
        ctx, actor, err = self._guard(event)
        if ctx is None:
            return err
        return await self._thermo_text(ctx, actor, value, markdown=False)

    @filter.llm_tool(name="sdtbu_ac_whoami")
    async def tool_whoami(self, event: AstrMessageEvent):
        """查看当前私聊用户绑定的账号、设备、保活状态、共享身份与已分享账号数量。只读，返回纯文本。

        Returns:
            账号与保活状态文本；未登录或不在私聊时返回提示。
        """
        ctx, actor, err = self._guard(event)
        if ctx is None:
            return err
        return self._whoami_text(ctx, actor, markdown=False)

    async def _send_login_qr(
        self,
        event: AstrMessageEvent,
        ctx: UserContext,
        uid: str,
        qr_path: Path,
    ) -> str:
        """Send a QR image outside the command reply chain (LLM tool path)."""
        caption = "请用企业微信扫描二维码登录（120 秒内有效，只需扫一次）："
        chain = MessageChain().message(caption)
        try:
            chain.file_image(str(qr_path))
        except AttributeError:
            try:
                chain.chain.append(Comp.Image.fromFileSystem(str(qr_path)))
            except AttributeError:
                return "二维码发送失败，请直接发送 /sacc login 指令重试。"
        try:
            await self.context.send_message(event.unified_msg_origin, chain)
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[sdtbu-ac] failed to push login QR: {exc!r}")
            return "二维码发送失败，请直接发送 /sacc login 指令重试。"
        self._spawn(
            self._complete_login(ctx, uid, event.unified_msg_origin)
        )
        return (
            "已把登录二维码发到你的私聊，请用企业微信在 120 秒内扫码确认。"
            "登录成功后会在私聊通知你。"
        )

    @filter.llm_tool(name="sdtbu_ac_login")
    async def tool_login(self, event: AstrMessageEvent):
        """发送企业微信扫码登录二维码，用于尚未登录或登录已过期的当前私聊用户。二维码会单独发到私聊，需用户扫码确认。返回纯文本。

        Returns:
            二维码发送结果文本；未登录时由本工具发起扫码，已在共享中则返回提示。
        """
        ctx, actor, err = self._guard(event)
        if ctx is None:
            return err
        if actor is not None and actor.shared:
            return (
                "你当前正在共享使用他人的设备，不能再登录自己的账号；"
                "如需切换，请先发送 /sacc logout 退出共享。"
            )
        uid, qr_path, problem = await self._prepare_qr_login(ctx)
        if qr_path is None:
            return problem
        return await self._send_login_qr(event, ctx, uid, qr_path)

    @filter.llm_tool(name="sdtbu_ac_logout")
    async def tool_logout(self, event: AstrMessageEvent):
        """退出登录或退出共享；仅在用户明确要求退出登录时调用。分享者本人调用会解除登录、关闭自动温控并撤销全部共享与未用邀请码；共享账号调用只退出共享。返回纯文本。

        Returns:
            退出结果文本。
        """
        return self._logout_text(event, markdown=False)

    @filter.llm_tool(name="sdtbu_ac_help")
    async def tool_help(self, event: AstrMessageEvent):
        """获取山东工商学院空调插件的全部指令与用法说明。只读，返回纯文本。

        Returns:
            帮助文本；群聊中返回仅私聊提示。
        """
        if not self._is_private(event):
            return GROUP_REFUSAL
        return HELP_TEXT
