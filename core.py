"""Access layer for the SDTBU dormitory air conditioner.

Pure ``httpx`` implementation with no AstrBot dependency, so the whole login
chain and the device control can be exercised by a plain script:

* CAS QR login, including the ``CASTGC`` -> ``ST`` -> ``JSESSIONID`` ->
  ``casLogin`` -> ``token`` exchange.
* Session persistence and keep-alive. ``CASTGC`` is the long-lived credential
  and is reused to mint a fresh ``token`` whenever the cached one stops working.
* Device control. ``operateDevice`` rejects partial payloads, so every command
  echoes back the full device object returned by ``getDeviceByNo``.
"""

from __future__ import annotations

import asyncio
import json
import math
import time
import uuid
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, quote

import httpx

ES_BASE = "https://es.sdtbu.edu.cn"
CAS_BASE = "https://cas.sdtbu.edu.cn"
CAS_SERVICE = f"{ES_BASE}/cas-api//cas/casRedirect"
HATCH_API = f"{ES_BASE}/hatch-api/api"
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36"
)

QR_POLL_INTERVAL = 2.0
QR_TIMEOUT = 120.0
COMMAND_MIN_INTERVAL = 6.5
TOKEN_REVALIDATE_WINDOW = 300.0
DEFAULT_KEEPALIVE_INTERVAL = 300.0
DEFAULT_GLOBAL_MIN_GAP = 1.0

SPEED_AUTO, SPEED_LOW, SPEED_MID, SPEED_HIGH = 0, 1, 2, 3
SPEED_NAMES = {0: "自动", 1: "低速", 2: "中速", 3: "高速"}
MODE_COOL, MODE_HEAT = 1, 0
MODE_NAMES = {1: "制冷", 0: "制热"}

ERROR_MESSAGES = {
    "设备信息不完整，请刷新页面后重试": "设备信息不完整：需先读取完整设备对象再回传",
    "请勿频繁操作": "操作过于频繁，请稍候再试",
}


class SdtbuError(Exception):
    """Base error for the air-conditioner service."""


class LoginRequired(SdtbuError):
    """No usable credential; the user has to scan the QR code again."""


class CommandRejected(SdtbuError):
    """The server accepted the request but refused the command."""


def _cookie_value(jar: httpx.Cookies, name: str) -> str:
    """Read a cookie without depending on domain matching.

    Args:
        jar: The client cookie jar.
        name: Cookie name to look up.

    Returns:
        The cookie value, or an empty string when absent.
    """
    for cookie in jar.jar:
        if cookie.name == name and cookie.value:
            return cookie.value
    return ""


def _query_value(url: str, name: str) -> str:
    """Extract a query parameter from a possibly fragment-embedded URL.

    Args:
        url: Absolute URL, with or without a ``#/`` fragment.
        name: Parameter name.

    Returns:
        The first value, or an empty string.
    """
    if "?" not in url:
        return ""
    return (parse_qs(url.split("?", 1)[1]).get(name) or [""])[0]


@dataclass
class Session:
    """Persisted credentials and identity of one student."""

    token: str = ""
    castgc: str = ""
    jsessionid: str = ""
    user_id: str = ""
    student_no: str = ""
    student_name: str = ""
    room_id: str = ""
    device_no: str = ""
    updated_at: float = 0.0
    token_checked_at: float = 0.0
    # Per-user isolation bookkeeping.
    owner: str = ""
    umo: str = ""
    login_at: float = 0.0
    last_ok_at: float = 0.0
    failed_count: int = 0
    next_keepalive_at: float = 0.0
    # Renewal counters, surfaced by /sacc stats.
    keepalive_runs: int = 0
    token_renewals: int = 0
    cookie_renewals: int = 0

    @property
    def has_credentials(self) -> bool:
        """Whether any credential is stored."""
        return bool(self.token or self.castgc)


def format_temp(value: Any) -> str:
    """Render a temperature for display, dropping a trailing ``.0``.

    Args:
        value: Number or numeric string; anything else renders as ``-``.

    Returns:
        ``"26"`` for ``26.0``, ``"25.5"`` for ``25.5``.
    """
    try:
        number = float(value)
    except (TypeError, ValueError):
        return "-"
    if not math.isfinite(number):
        return "-"
    return f"{number:g}"


def format_renewals(session: Session) -> str:
    """Render the credential-renewal counters for ``/sacc stats``.

    Args:
        session: Session whose counters are shown.

    Returns:
        One line, e.g. ``认证：保活 24 次 · token 续期 3 次 · cookie 轮换 1 次``.
    """
    return (
        f"认证：保活 {int(session.keepalive_runs)} 次 · "
        f"token 续期 {int(session.token_renewals)} 次 · "
        f"cookie 轮换 {int(session.cookie_renewals)} 次"
    )


class SessionStore:
    """JSON-file session persistence."""

    def __init__(self, path: Path) -> None:
        self.path = path

    def load(self) -> Session:
        """Load the session from disk, returning an empty one on any error."""
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return Session()
        if not isinstance(raw, dict):
            return Session()
        known = set(Session.__dataclass_fields__)
        return Session(**{k: v for k, v in raw.items() if k in known})

    def save(self, session: Session) -> None:
        """Persist the session, creating the parent directory when needed."""
        session.updated_at = time.time()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.write_text(
            json.dumps(asdict(session), ensure_ascii=False, indent=2),
            encoding="utf-8",
        )

    def clear(self) -> None:
        """Delete the stored session file if it exists."""
        self.path.unlink(missing_ok=True)


class RequestGate:
    """Serialize outbound requests so concurrent users never burst the API.

    Every ``CasAuth`` client of one plugin instance shares a single gate, which
    turns a burst from N users into a strictly spaced sequence. The campus
    service rate-limits by source, not by student, so parallelism buys nothing
    and only invites interception.

    Attributes:
        min_gap: Minimum seconds between two consecutive requests.
    """

    def __init__(self, min_gap: float = DEFAULT_GLOBAL_MIN_GAP) -> None:
        self.min_gap = max(0.0, float(min_gap))
        self._lock = asyncio.Lock()
        self._last = 0.0

    async def wait(self) -> None:
        """Block until the caller is allowed to issue a request."""
        async with self._lock:
            if self.min_gap > 0 and self._last > 0:
                delta = self._last + self.min_gap - time.monotonic()
                if delta > 0:
                    await asyncio.sleep(delta)
            self._last = time.monotonic()

    async def __call__(self, request: Any) -> None:
        """httpx ``request`` event hook."""
        await self.wait()


class CasAuth:
    """CAS QR-code login and token keep-alive."""

    def __init__(
        self,
        store: SessionStore,
        client: httpx.AsyncClient | None = None,
        gate: RequestGate | None = None,
    ) -> None:
        self.store = store
        self.session = store.load()
        self.client = client or httpx.AsyncClient(
            timeout=httpx.Timeout(20.0, connect=10.0),
            follow_redirects=False,
            headers={"User-Agent": USER_AGENT},
            event_hooks={"request": [gate]} if gate is not None else None,
        )
        self._login_lock = asyncio.Lock()

    async def aclose(self) -> None:
        """Close the underlying HTTP client."""
        await self.client.aclose()

    # ------------------------------------------------------------------ QR

    def new_qr(self) -> tuple[str, str]:
        """Build a fresh login QR code.

        The uuid is generated locally; the CAS server only learns it when the
        polling request arrives.

        Returns:
            A ``(uuid, qr_content)`` tuple.
        """
        uid = str(uuid.uuid4())
        content = (
            f"{CAS_BASE}/cas/qyQrLogin?uuid={uid}&service={quote(CAS_SERVICE, safe='')}"
        )
        return uid, content

    async def check_scan_once(self, uid: str) -> dict[str, Any] | None:
        """Poll the scan status once.

        Args:
            uid: The uuid rendered into the QR code.

        Returns:
            The parsed JSON payload when the code has been scanned, else None.
        """
        resp = await self.client.get(
            f"{CAS_BASE}/cas/checkQRCodeScan",
            params={"uuid": uid},
            headers={"User-Agent": USER_AGENT, "Referer": f"{CAS_BASE}/cas/login"},
        )
        body = resp.text.strip()
        if not body:
            return None
        castgc = _cookie_value(self.client.cookies, "CASTGC")
        if castgc:
            self.session.castgc = castgc
            self.store.save(self.session)
        try:
            payload = json.loads(body)
        except ValueError:
            payload = {"raw": body}
        return payload if isinstance(payload, dict) else {"raw": body}

    async def wait_for_scan(
        self,
        uid: str,
        timeout: float = QR_TIMEOUT,
        interval: float = QR_POLL_INTERVAL,
        on_progress: Callable[[float], None] | None = None,
    ) -> dict[str, Any]:
        """Block until the QR code is scanned or the timeout expires.

        Args:
            uid: The uuid rendered into the QR code.
            timeout: Maximum seconds to wait.
            interval: Seconds between polls (the web UI uses 2s).
            on_progress: Optional callback receiving elapsed seconds.

        Returns:
            The scan payload returned by the server.

        Raises:
            LoginRequired: The code expired before being scanned.
        """
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            payload = await self.check_scan_once(uid)
            if payload is not None:
                return payload
            if on_progress is not None:
                on_progress(timeout - (deadline - time.monotonic()))
            await asyncio.sleep(interval)
        raise LoginRequired("二维码已过期，请重新生成")

    # ------------------------------------------------------------- exchange

    def _set_castgc(self, castgc: str) -> None:
        """Put the CASTGC into the cookie jar so redirects carry it."""
        self.client.cookies.set("CASTGC", castgc, domain="cas.sdtbu.edu.cn", path="/")
        self.session.castgc = castgc

    async def login_with_castgc(self, castgc: str | None = None) -> Session:
        """Mint a fresh token from a stored CASTGC.

        Args:
            castgc: Credential to use; defaults to the stored one.

        Returns:
            The refreshed session.

        Raises:
            LoginRequired: The CASTGC is missing or no longer accepted.
            SdtbuError: An intermediate hop returned an unexpected payload.
        """
        async with self._login_lock:
            ticket_source = castgc or self.session.castgc
            if not ticket_source:
                raise LoginRequired("没有可用的 CAS 凭据，请扫码登录")
            previous_castgc = self.session.castgc
            self._set_castgc(ticket_source)

            st = await self._fetch_service_ticket()
            jsessionid = await self._fetch_jsessionid(st)
            params = await self._fetch_single_point_params(jsessionid)
            token = await self._cas_login(params, jsessionid)

            self.session.token = token
            self.session.jsessionid = jsessionid
            self.session.token_checked_at = time.time()
            rotated = _cookie_value(self.client.cookies, "CASTGC")
            if rotated:
                self.session.castgc = rotated
                if previous_castgc and rotated != previous_castgc:
                    self.session.cookie_renewals = (
                        int(self.session.cookie_renewals) + 1
                    )
            self.session.token_renewals = int(self.session.token_renewals) + 1
            self.store.save(self.session)
            return self.session

    async def _fetch_service_ticket(self) -> str:
        """Trade the CASTGC for a service ticket."""
        resp = await self.client.get(
            f"{CAS_BASE}/cas/login",
            params={"service": CAS_SERVICE},
            headers={"User-Agent": USER_AGENT},
        )
        location = resp.headers.get("location", "")
        ticket = _query_value(location, "ticket")
        if not ticket:
            raise LoginRequired("CAS 凭据已失效，请重新扫码登录")
        return ticket

    async def _fetch_jsessionid(self, service_ticket: str) -> str:
        """Validate the service ticket and capture the app session id."""
        resp = await self.client.get(
            f"{ES_BASE}/cas-api//cas/casRedirect?ticket={service_ticket}",
            headers={"User-Agent": USER_AGENT},
        )
        jsessionid = _cookie_value(self.client.cookies, "JSESSIONID")
        if not jsessionid:
            location = resp.headers.get("location", "")
            jsessionid = _query_value(location, "JSESSIONID")
        if not jsessionid:
            raise SdtbuError("CAS 换票未返回 JSESSIONID")
        return jsessionid

    async def _fetch_single_point_params(self, jsessionid: str) -> str:
        """Read the query string that the SPA uses to call ``casLogin``."""
        resp = await self.client.get(
            f"{ES_BASE}/cas-api//cas/casRedirect",
            headers={"User-Agent": USER_AGENT, "Cookie": f"JSESSIONID={jsessionid}"},
        )
        location = resp.headers.get("location", "")
        if "single-point-login" not in location:
            raise SdtbuError(
                f"casRedirect 未返回单点登录参数：{location or resp.status_code}"
            )
        params = location.split("?", 1)[1] if "?" in location else ""
        if not params:
            raise SdtbuError("单点登录参数为空")
        return params

    async def _cas_login(self, params: str, jsessionid: str) -> str:
        """Exchange the single-point parameters for the app token."""
        query = params if "openId=" in params else f"{params}&openId="
        resp = await self.client.get(
            f"{HATCH_API}/casLogin?{query}",
            headers={
                "User-Agent": USER_AGENT,
                "Cookie": f"JSESSIONID={jsessionid}",
                "Referer": f"{ES_BASE}//",
                "Accept": "*/*",
                "token": "null",
            },
        )
        try:
            payload = resp.json()
        except ValueError as exc:
            raise SdtbuError(
                f"casLogin 返回了非 JSON 响应（HTTP {resp.status_code}）"
            ) from exc
        token = (
            (payload.get("data") or {}).get("token")
            if isinstance(payload, dict)
            else None
        )
        if not token:
            raise SdtbuError(f"casLogin 未返回 token：{str(payload)[:200]}")
        return token

    # ------------------------------------------------------------ keepalive

    async def fetch_user_info(self, token: str | None = None) -> dict[str, Any]:
        """Call ``userInfo`` and cache the identity fields it returns.

        Args:
            token: Token to use; defaults to the stored one.

        Returns:
            The raw ``data`` object.

        Raises:
            SdtbuError: The response shape is not the expected envelope.
        """
        use = token or self.session.token
        if not use:
            raise LoginRequired("尚未登录")
        resp = await self.client.get(
            f"{HATCH_API}/userInfo",
            headers={
                "token": use,
                "User-Agent": USER_AGENT,
                "Referer": f"{ES_BASE}//",
            },
        )
        payload = resp.json() if resp.content else {}
        if (
            resp.status_code != 200
            or not isinstance(payload, dict)
            or payload.get("code") != 0
        ):
            raise SdtbuError(f"userInfo 校验失败（HTTP {resp.status_code}）")
        data = payload.get("data") or {}
        self.session.user_id = str(data.get("id") or self.session.user_id)
        self.session.student_no = str(data.get("username") or self.session.student_no)
        self.session.student_name = str(
            data.get("nickname") or self.session.student_name
        )
        self.session.room_id = str(data.get("roomId") or self.session.room_id)
        self.store.save(self.session)
        return data

    async def validate_token(self, token: str | None = None) -> bool:
        """Check whether the token still works."""
        try:
            await self.fetch_user_info(token)
        except (SdtbuError, httpx.HTTPError, ValueError):
            return False
        return True

    async def ensure_token(self, force: bool = False) -> str:
        """Return a working token, refreshing it from CASTGC when needed.

        Args:
            force: Skip the cached validity window and verify right away.

        Returns:
            A token accepted by ``hatch-api``.

        Raises:
            LoginRequired: Neither the token nor the CASTGC is usable.
        """
        session = self.session
        fresh_enough = (
            session.token
            and not force
            and time.time() - session.token_checked_at < TOKEN_REVALIDATE_WINDOW
        )
        if fresh_enough:
            return session.token
        if session.token and await self.validate_token(session.token):
            session.token_checked_at = time.time()
            self.store.save(session)
            return session.token
        session.token = ""
        self.store.save(session)
        if session.castgc:
            try:
                await self.login_with_castgc(session.castgc)
            except (LoginRequired, SdtbuError, httpx.HTTPError):
                pass
        if self.session.token:
            return self.session.token
        raise LoginRequired("登录已过期，请使用 /sacc login 重新扫码")


def render_qr_png(content: str, path: Path) -> Path:
    """Render a QR code to a PNG file.

    Args:
        content: Text encoded into the QR code.
        path: Destination file path.

    Returns:
        The written path.

    Raises:
        RuntimeError: The ``qrcode`` package is unavailable.
    """
    try:
        import qrcode
    except ImportError as exc:  # pragma: no cover - dependency guard
        raise RuntimeError(
            "缺少 qrcode 依赖，请执行 pip install qrcode 或重载插件以自动安装"
        ) from exc
    path.parent.mkdir(parents=True, exist_ok=True)
    image = qrcode.make(content, box_size=10, border=2)
    image.save(path)
    return path


class AcController:
    """Reads and controls one air-conditioner device."""

    def __init__(
        self,
        auth: CasAuth,
        device_no: str = "",
        min_interval: float = COMMAND_MIN_INTERVAL,
    ) -> None:
        self.auth = auth
        self._device_no = device_no
        self._min_interval = max(0.0, float(min_interval))
        self._lock = asyncio.Lock()
        self._last_command_at = 0.0

    # -------------------------------------------------------------- helpers

    async def _headers(self) -> dict[str, str]:
        token = await self.auth.ensure_token()
        return {
            "token": token,
            "User-Agent": USER_AGENT,
            "Referer": f"{ES_BASE}//",
            "Accept": "*/*",
        }

    @staticmethod
    def _unwrap(payload: Any) -> Any:
        if not isinstance(payload, dict):
            raise SdtbuError("服务端返回了非预期数据")
        if payload.get("code") != 0:
            message = str(payload.get("msg") or payload)
            raise SdtbuError(ERROR_MESSAGES.get(message, message))
        return payload.get("data")

    async def _get(self, path: str, params: dict[str, Any] | None = None) -> Any:
        resp = await self.auth.client.get(
            f"{HATCH_API}/{path}",
            params=params,
            headers=await self._headers(),
        )
        if resp.status_code != 200:
            raise SdtbuError(f"请求失败（HTTP {resp.status_code}）：{path}")
        return self._unwrap(resp.json())

    async def _post(self, path: str, body: dict[str, Any]) -> Any:
        headers = await self._headers()
        headers["Content-Type"] = "application/json"
        resp = await self.auth.client.post(
            f"{HATCH_API}/{path}",
            json=body,
            headers=headers,
        )
        if resp.status_code != 200:
            raise SdtbuError(f"请求失败（HTTP {resp.status_code}）：{path}")
        return self._unwrap(resp.json())

    # --------------------------------------------------------------- device

    async def device_no(self) -> str:
        """Resolve the air-conditioner device number, caching the result."""
        if self._device_no:
            return self._device_no
        if self.auth.session.device_no:
            self._device_no = self.auth.session.device_no
            return self._device_no
        rooms = await self._get("sdgongshang/roomstudent/getRoomsByStudentId")
        if not rooms:
            raise SdtbuError("该账号未绑定宿舍房间")
        room = rooms[0]
        devices = await self._get(
            "sdgongshang/device/getDeviceByRoomId", params={"roomId": room["id"]}
        )
        aircon = next((d for d in devices or [] if d.get("deviceType") == 2), None)
        if not aircon:
            raise SdtbuError("该房间未绑定空调设备")
        self._device_no = str(aircon["deviceNo"])
        self.auth.session.device_no = self._device_no
        self.auth.session.room_id = str(room["id"])
        self.auth.store.save(self.auth.session)
        return self._device_no

    async def get_device(self) -> dict[str, Any]:
        """Read the full device object."""
        device_no = await self.device_no()
        data = await self._get(
            "sdgongshang/device/getDeviceByNo", params={"deviceNo": device_no}
        )
        if not isinstance(data, dict):
            raise SdtbuError("设备信息为空")
        room = self.auth.session.room_id
        if room and not data.get("roomId"):
            data["roomId"] = room
        return data

    # -------------------------------------------------------------- control

    async def _throttle(self) -> None:
        """Enforce the observed 6.5s minimum spacing between commands."""
        wait = self._min_interval - (time.monotonic() - self._last_command_at)
        if wait > 0:
            await asyncio.sleep(wait)

    async def _wait_process_result(self, msg_id: str) -> dict[str, Any]:
        device_no = await self.device_no()
        last: dict[str, Any] = {}
        for _ in range(8):
            await asyncio.sleep(1.2)
            data = await self._get(
                "sdgongshang/device/getProcessResult",
                params={"msgId": msg_id, "deviceNo": device_no},
            )
            if isinstance(data, dict):
                last = data
                if data.get("processResult") in (2, 3):
                    return data
        return last or {"processResult": -1, "processMsg": "未收到设备回执"}

    async def send(
        self,
        command_key: str,
        mutate: Callable[[dict[str, Any]], None] | None = None,
        device: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Send one command and wait for the device receipt.

        Args:
            command_key: One of ``AirOpen``, ``AirClose``, ``AirWriteSpeed``,
                ``AirWriteSettingTemp``, ``AirWriteMode``, ``AirReadAllParameter``.
            mutate: Callback editing the device copy right before sending.
            device: Pre-fetched device object to avoid a second read.

        Returns:
            The process-result payload, augmented with ``commandKey``.

        Raises:
            CommandRejected: The device reported a failure.
        """
        async with self._lock:
            await self._throttle()
            source = device or await self.get_device()
            body = json.loads(json.dumps(source))
            body["commandKey"] = command_key
            body["studentName"] = await self._student_name()
            if mutate is not None:
                mutate(body)
            self._last_command_at = time.monotonic()
            data = await self._post("sdgongshang/device/operateDevice", body)
            msg_id = str((data or {}).get("msgId") or "")
            if not msg_id:
                raise SdtbuError("下发的指令未返回 msgId")
            result = await self._wait_process_result(msg_id)
            result["commandKey"] = command_key
            if result.get("processResult") not in (2, None):
                raise CommandRejected(str(result.get("processMsg") or "设备执行失败"))
            return result

    async def _student_name(self) -> str:
        if not self.auth.session.student_name:
            await self.auth.fetch_user_info()
        return self.auth.session.student_name or "unknown"

    # ------------------------------------------------------------- semantic

    async def set_speed(self, speed: int) -> dict[str, Any]:
        """Set the fan speed. 0=auto, 1=low, 2=medium, 3=high."""
        if speed not in SPEED_NAMES:
            raise SdtbuError("风速取值必须为 0(自动) / 1(低速) / 2(中速) / 3(高速)")
        return await self.send(
            "AirWriteSpeed",
            lambda body: body["deviceFan"].__setitem__("windSpeed", speed),
        )

    async def set_temperature(self, value: float) -> tuple[float, str]:
        """Set the target temperature and report what the device settled on.

        ``minTemp``/``maxTemp`` are advisory values published by the server:
        the API does not reject out-of-range writes and only the lower bound is
        guarded in hardware.  Fractional values are accepted too — the web UI
        forwards them verbatim — so the request is rounded to one decimal and
        sent as-is, then the device is re-read so the caller can report the
        value that actually took effect instead of an assumed clamp.

        Args:
            value: Requested temperature in Celsius.

        Returns:
            A ``(applied, note)`` tuple.  ``note`` is empty when the request
            took effect unchanged inside the advertised range; otherwise it
            explains the deviation.

        Raises:
            SdtbuError: ``value`` is not a finite number.
        """
        try:
            target = round(float(value), 1)
        except (TypeError, ValueError) as exc:
            raise SdtbuError("温度必须是数字") from exc
        if not math.isfinite(target):
            raise SdtbuError("温度必须是有限数字")
        device = await self.get_device()
        fan = device.get("deviceFan") or {}
        low = int(fan.get("minTemp") or 18)
        high = int(fan.get("maxTemp") or 24)
        # The web UI sends a bare integer for whole degrees and a decimal
        # otherwise; mirror that so the body stays byte-similar to the app.
        payload_value: float | int = (
            int(target) if float(target).is_integer() else target
        )
        await self.send(
            "AirWriteSettingTemp",
            lambda body: body["deviceFan"].__setitem__("tempSetting", payload_value),
            device=device,
        )
        applied = target
        try:
            fresh = await self.get_device()
            applied = float((fresh.get("deviceFan") or {}).get("tempSetting", target))
        except (SdtbuError, httpx.HTTPError, TypeError, ValueError):
            return target, "已下发，但回读失败；实际生效值请用 /sacc stats 确认"
        out_of_range = target < low or target > high
        if abs(applied - target) > 0.05:
            note = (
                f"请求 {format_temp(target)}°C 超出可调范围 {low}–{high}°C，"
                f"设备实际生效 {format_temp(applied)}°C"
            )
        elif out_of_range:
            note = (
                f"请求 {format_temp(target)}°C 超出可调范围 {low}–{high}°C，"
                f"设备实际接受 {format_temp(applied)}°C"
            )
        else:
            note = ""
        return applied, note

    async def set_power(self, on: bool) -> dict[str, Any]:
        """Turn the air conditioner on or off."""
        return await self.send("AirOpen" if on else "AirClose")

    async def set_mode(self, mode: int) -> dict[str, Any]:
        """Set the running mode. 1=cool, 0=heat."""
        if mode not in MODE_NAMES:
            raise SdtbuError("模式取值必须为 1(制冷) 或 0(制热)")
        return await self.send(
            "AirWriteMode", lambda body: body["deviceFan"].__setitem__("fanModel", mode)
        )

    async def read_all(self) -> dict[str, Any]:
        """Ask the device to report every parameter."""
        return await self.send("AirReadAllParameter")

    # --------------------------------------------------------------- output

    @staticmethod
    def describe(device: dict[str, Any]) -> str:
        """Render a compact human-readable state block."""
        fan = device.get("deviceFan") or {}
        power = "已开启" if fan.get("fanStatus") == 1 else "已关闭"
        speed = SPEED_NAMES.get(fan.get("windSpeed"), "未知")
        mode = MODE_NAMES.get(fan.get("fanModel"), "未知")
        low = int(fan.get("minTemp") or 18)
        high = int(fan.get("maxTemp") or 24)
        location = "".join(
            str(device.get(key) or "")
            for key in ("campusTitle", "buildingTitle", "floorTitle", "roomNo")
        )
        lines = [
            f"设备 {device.get('deviceNo', '-')}"
            + (f" · {location}" if location else ""),
            f"运行状态：{power}",
            f"室内温度：{format_temp(fan.get('currentTemp'))}°C",
            f"设定温度：{format_temp(fan.get('tempSetting'))}°C（可调 {low}–{high}）",
            f"风速：{speed}",
            f"模式：{mode}",
        ]
        balance = device.get("balance")
        battery = device.get("roomBattery") or device.get("battery")
        if balance is not None or battery is not None:
            lines.append(f"余额：{balance} 元 · 电表 {battery} 度")
        return "\n".join(lines)


@dataclass
class DeviceSnapshot:
    """Convenience view over a raw device object."""

    device_no: str = ""
    power_on: bool = False
    room_temp: float | None = None
    target_temp: float | None = None
    speed: int = -1
    mode: int = -1
    extra: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_device(cls, device: dict[str, Any]) -> DeviceSnapshot:
        """Build a snapshot from a ``getDeviceByNo`` payload."""
        fan = device.get("deviceFan") or {}
        return cls(
            device_no=str(device.get("deviceNo") or ""),
            power_on=fan.get("fanStatus") == 1,
            room_temp=fan.get("currentTemp"),
            target_temp=fan.get("tempSetting"),
            speed=int(fan.get("windSpeed", -1)),
            mode=int(fan.get("fanModel", -1)),
        )
