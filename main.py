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
        MODE_COOL,
        MODE_HEAT,
        MODE_NAMES,
        SPEED_AUTO,
        SPEED_HIGH,
        SPEED_LOW,
        SPEED_MID,
        SPEED_NAMES,
        AcController,
        CasAuth,
        CommandRejected,
        LoginRequired,
        RequestGate,
        SdtbuError,
        Session,
        SessionStore,
        format_renewals,
        format_temp,
        render_qr_png,
    )
except ImportError:  # imported as a top-level module by tooling
    from core import (  # type: ignore[no-redef]
        DEFAULT_GLOBAL_MIN_GAP,
        DEFAULT_KEEPALIVE_INTERVAL,
        MODE_COOL,
        MODE_HEAT,
        MODE_NAMES,
        SPEED_AUTO,
        SPEED_HIGH,
        SPEED_LOW,
        SPEED_MID,
        SPEED_NAMES,
        AcController,
        CasAuth,
        CommandRejected,
        LoginRequired,
        RequestGate,
        SdtbuError,
        Session,
        SessionStore,
        format_renewals,
        format_temp,
        render_qr_png,
    )

HELP_TEXT = """山东工商学院宿舍空调控制（仅私聊）

/sacc stats          查看室温、设定温度、运行状态与认证续约次数
/sacc h|m|l|a        风速：高速 / 中速 / 低速 / 自动
/sacc temp <温度>    设定温度，支持小数（超出 18–24 仍会下发，并回报实际生效值）
/sacc on|off         开启 / 关闭
/sacc mode cool|heat 制冷 / 制热
/sacc login          扫码登录（绑定你本人的账号，登录后每 5 分钟保活）
/sacc whoami         查看当前绑定的账号与保活状态
/sacc logout         解除本机保存的登录
/sacc help           显示本帮助

每个私聊对象互相独立：你只会看到、也只会控制自己宿舍的空调。"""

GROUP_REFUSAL = (
    "空调控制只在私聊里使用：群里无法区分每个人的宿舍，"
    "请私聊我发送 /sacc help。"
)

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
ALERT_AFTER_FAILURES = 3
MAX_BACKOFF = 1800.0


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
        self._migrate_legacy_session()

        self._device_no = str(self.config.get("device_no") or "").strip()
        self._interval = self._positive(
            self.config.get("keepalive_interval"), DEFAULT_KEEPALIVE_INTERVAL
        )
        self._stagger = self._positive(self.config.get("keepalive_stagger"), 3.0)
        self._command_gap = self._positive(self.config.get("command_interval"), 6.5)
        self._idle_ttl = self._positive(self.config.get("idle_ttl"), 1800.0)
        self._gate = RequestGate(
            self._positive(self.config.get("global_min_gap"), DEFAULT_GLOBAL_MIN_GAP)
        )

        self._live: dict[str, UserContext] = {}
        self._background: set[asyncio.Task[Any]] = set()
        self._keepalive_task: asyncio.Task[Any] | None = None

    # ------------------------------------------------------------- lifecycle

    async def initialize(self) -> None:
        """Start the keep-alive scheduler."""
        self._keepalive_task = asyncio.create_task(self._keepalive_loop())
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

    def _guard(self, event: AstrMessageEvent) -> tuple[UserContext | None, str]:
        """Reject group chats and unidentifiable senders, then resolve the user."""
        if not self._is_private(event):
            return None, GROUP_REFUSAL
        key = self._sender_key(event)
        if not key:
            return None, "无法识别你的身份（sender_id 为空），请私聊重试。"
        return self._ctx(key), ""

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

    async def _state_text(self, ctx: UserContext) -> str:
        device = await ctx.ac.get_device()
        return AcController.describe(device)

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

    # -------------------------------------------------------------- commands

    @sacc.command("help")
    async def cmd_help(self, event: AstrMessageEvent):
        """显示空调插件帮助"""
        if not self._is_private(event):
            yield event.plain_result(GROUP_REFUSAL)
            return
        yield event.plain_result(HELP_TEXT)

    @sacc.command("stats", alias={"status"})
    async def cmd_stats(self, event: AstrMessageEvent):
        """查看室温、设定温度与运行状态"""
        ctx, err = self._guard(event)
        if ctx is None:
            yield event.plain_result(err)
            return
        try:
            text = await self._state_text(ctx)
        except Exception as exc:  # noqa: BLE001
            yield event.plain_result(self._error_text(exc))
            return
        yield event.plain_result(f"{text}\n{format_renewals(ctx.auth.session)}")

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
        ctx, err = self._guard(event)
        if ctx is None:
            return event.plain_result(err)
        try:
            await ctx.ac.set_speed(speed)
            state = await self._state_text(ctx)
        except Exception as exc:  # noqa: BLE001
            return event.plain_result(self._error_text(exc))
        return event.plain_result(f"已切换风速：{SPEED_NAMES[speed]}\n\n{state}")

    @sacc.command("temp")
    async def cmd_temp(self, event: AstrMessageEvent, value: float = 0.0):
        """设定温度

        Args:
            value(float): 目标温度，单位摄氏度
        """
        ctx, err = self._guard(event)
        if ctx is None:
            yield event.plain_result(err)
            return
        if not value:
            yield event.plain_result("请提供目标温度，例如：/sacc temp 24")
            return
        try:
            applied, note = await ctx.ac.set_temperature(value)
            state = await self._state_text(ctx)
        except Exception as exc:  # noqa: BLE001
            yield event.plain_result(self._error_text(exc))
            return
        head = f"已设定温度：{format_temp(applied)}°C"
        if note:
            head += f"\n{note}"
        yield event.plain_result(f"{head}\n\n{state}")

    @sacc.command("on")
    async def cmd_on(self, event: AstrMessageEvent):
        """开启空调"""
        ctx, err = self._guard(event)
        if ctx is None:
            yield event.plain_result(err)
            return
        try:
            await ctx.ac.set_power(True)
            state = await self._state_text(ctx)
        except Exception as exc:  # noqa: BLE001
            yield event.plain_result(self._error_text(exc))
            return
        yield event.plain_result(f"已开启空调\n\n{state}")

    @sacc.command("off")
    async def cmd_off(self, event: AstrMessageEvent):
        """关闭空调"""
        ctx, err = self._guard(event)
        if ctx is None:
            yield event.plain_result(err)
            return
        try:
            await ctx.ac.set_power(False)
            state = await self._state_text(ctx)
        except Exception as exc:  # noqa: BLE001
            yield event.plain_result(self._error_text(exc))
            return
        yield event.plain_result(f"已关闭空调\n\n{state}")

    @sacc.command("mode")
    async def cmd_mode(self, event: AstrMessageEvent, mode: str = ""):
        """切换制冷或制热

        Args:
            mode(string): cool 或 heat
        """
        ctx, err = self._guard(event)
        if ctx is None:
            yield event.plain_result(err)
            return
        key = mode.strip().lower()
        if not key:
            yield event.plain_result(
                "请选择模式，例如：/sacc mode cool 或 /sacc mode heat"
            )
            return
        if key not in MODE_INPUTS:
            yield event.plain_result("模式仅支持 cool(制冷) 或 heat(制热)")
            return
        value = MODE_INPUTS[key]
        try:
            await ctx.ac.set_mode(value)
            state = await self._state_text(ctx)
        except Exception as exc:  # noqa: BLE001
            yield event.plain_result(self._error_text(exc))
            return
        yield event.plain_result(f"已切换模式：{MODE_NAMES[value]}\n\n{state}")

    @sacc.command("login")
    async def cmd_login(self, event: AstrMessageEvent):
        """扫码登录空调系统"""
        ctx, err = self._guard(event)
        if ctx is None:
            yield event.plain_result(err)
            return
        async with ctx.lock:
            uid, content = ctx.auth.new_qr()
        qr_path = self._data_dir / f"login-qr-{self._digest(ctx.key)}.png"
        qr_path.unlink(missing_ok=True)
        try:
            render_qr_png(content, qr_path)
        except Exception as exc:  # noqa: BLE001
            yield event.plain_result(f"二维码生成失败：{exc}")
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

    @sacc.command("whoami")
    async def cmd_whoami(self, event: AstrMessageEvent):
        """查看当前绑定的账号与保活状态"""
        ctx, err = self._guard(event)
        if ctx is None:
            yield event.plain_result(err)
            return
        session = ctx.auth.session
        if not session.has_credentials:
            yield event.plain_result(
                "当前还没有登录记录。发送 /sacc login 扫码绑定你自己的账号。"
            )
            return
        lines = [
            f"身份：{ctx.key}",
            f"本地槽位：{self._digest(ctx.key)}",
            f"学号：{session.student_no or '—'}  {session.student_name or ''}".rstrip(),
            f"设备：{session.device_no or self._device_no or '自动发现'}",
            f"登录时间：{_fmt_time(session.login_at)}",
            f"最近一次保活成功：{_fmt_time(session.last_ok_at)}"
            f"（连续失败 {session.failed_count} 次）",
            f"下次保活：{_fmt_time(session.next_keepalive_at)}",
        ]
        yield event.plain_result("\n".join(lines))

    @sacc.command("logout")
    async def cmd_logout(self, event: AstrMessageEvent):
        """解除本机保存的登录"""
        ctx, err = self._guard(event)
        if ctx is None:
            yield event.plain_result(err)
            return
        ctx.store.clear()
        ctx.auth.session = ctx.store.load()
        ctx.auth.client.cookies.clear()
        self._live.pop(ctx.key, None)
        yield event.plain_result(
            "已解除你这个账号在本机的登录，其他用户不受影响。"
            "下次控制前请重新 /sacc login。"
        )

    # ------------------------------------------------------------- llm tools

    @filter.llm_tool(name="sdtbu_ac_status")
    async def tool_status(self, event: AstrMessageEvent):
        """查询山东工商学院宿舍空调的当前状态，包括室温、设定温度、风速、模式和开关状态。

        Returns:
            当前状态文本；未登录或不在私聊时返回提示。
        """
        ctx, err = self._guard(event)
        if ctx is None:
            return err
        try:
            return await self._state_text(ctx)
        except Exception as exc:  # noqa: BLE001
            return self._error_text(exc)

    @filter.llm_tool(name="sdtbu_ac_control")
    async def tool_control(
        self,
        event: AstrMessageEvent,
        action: str = "",
        value: str = "",
    ):
        """控制山东工商学院宿舍空调，可调风速、设定温度、开关和模式。

        Args:
            action(string): 操作类型，取值 speed（风速）、temp（设定温度）、power（开关）、mode（模式）。
            value(string): speed 取 auto/low/mid/high；temp 取摄氏度数字如 24 或 25.5（保留一位小数，超出 18–24 也会下发，返回值以设备回读为准）；power 取 on/off；mode 取 cool/heat。

        Returns:
            执行结果与最新状态文本。
        """
        ctx, err = self._guard(event)
        if ctx is None:
            return err
        action_key = (action or "").strip().lower()
        value_key = (value or "").strip().lower()
        try:
            if action_key == "speed":
                if value_key not in SPEED_INPUTS:
                    return "speed 的取值必须是 auto / low / mid / high"
                await ctx.ac.set_speed(SPEED_INPUTS[value_key])
                note = f"风速已设为 {SPEED_NAMES[SPEED_INPUTS[value_key]]}"
            elif action_key == "temp":
                if not value_key:
                    return "temp 需要提供目标温度，例如 24"
                applied, clamp_note = await ctx.ac.set_temperature(float(value_key))
                note = f"设定温度已设为 {format_temp(applied)}°C"
                if clamp_note:
                    note += f"（{clamp_note}）"
            elif action_key == "power":
                if value_key not in {"on", "off"}:
                    return "power 的取值必须是 on 或 off"
                await ctx.ac.set_power(value_key == "on")
                note = f"空调已{'开启' if value_key == 'on' else '关闭'}"
            elif action_key == "mode":
                if value_key not in MODE_INPUTS:
                    return "mode 的取值必须是 cool 或 heat"
                await ctx.ac.set_mode(MODE_INPUTS[value_key])
                note = f"模式已设为 {MODE_NAMES[MODE_INPUTS[value_key]]}"
            else:
                return "action 必须是 speed / temp / power / mode 之一"
            state = await self._state_text(ctx)
            return f"{note}\n\n{state}"
        except Exception as exc:  # noqa: BLE001
            return self._error_text(exc)
