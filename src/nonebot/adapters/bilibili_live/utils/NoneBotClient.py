"""
NoneBotClient

由 NoneBot 驱动承载的 `BiliAPIClient` 实现（HTTP + WebSocket + 流式下载）。

全部请求都经 NoneBot 注册的驱动适配器发出：HTTP 走 `Driver.request`，流式下载走
`Driver.stream_request`，WebSocket 走 `Driver.websocket`，用户配置的 `DRIVER` 因此对本库继续生效。

使用前须确保 NoneBot 已完成 `nonebot.init()`，且所注册的驱动同时实现 `HTTPClientMixin` 与
`WebSocketClientMixin`（如 `~aiohttp`、`~httpx+~websockets`）。驱动能力的校验由使用方在实例化
本类之前完成，本模块不再重复校验。

驱动层带来的限制：

- 驱动响应不带重定向后的最终 URL，`BiliAPIResponse.url` 为请求 URL；
- 驱动始终跟随重定向，`allow_redirects=False` 不生效；
- `verify_ssl` / `trust_env` 在驱动层无对应配置，不生效，请求是否经环境 / 系统代理由驱动自身的默认行为决定；
- 每次请求都新建连接，没有连接池复用。

用法::

    import nonebot
    from bilibili_api import register_client

    from NoneBotClient import NoneBotClient

    nonebot.init()  # 读取 .env 中的 DRIVER 配置
    register_client("nonebot", NoneBotClient, {"chunk_size": 262144})
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Awaitable
from contextlib import AsyncExitStack, suppress
from dataclasses import dataclass, field
import os
from typing import IO, TYPE_CHECKING, Any, TypeVar, cast
import warnings

import nonebot
from nonebot.drivers import Driver, Request, Response, Timeout, WebSocket
from nonebot.exception import WebSocketClosed
from typing_extensions import override

from bilibili_api.exceptions import ArgsException, NetworkException
from bilibili_api.utils.network import (
    BiliAPIClient,
    BiliAPIFile,
    BiliAPIResponse,
    BiliWsMsgType,
    request_log,
)

if TYPE_CHECKING:
    from abc import ABC

    from nonebot.drivers import HTTPClientMixin, WebSocketClientMixin

    class _MixedDriver(Driver, HTTPClientMixin, WebSocketClientMixin, ABC):
        """同时具备 HTTP 与 WebSocket 客户端能力的驱动；Python 没有交集类型，以此类代指。"""


_T = TypeVar("_T")

_NORMAL_CLOSE_CODES: frozenset[int] = frozenset({1000, 1001})
"""对端正常关闭的 WebSocket 关闭码：1000 正常关闭，1001 对端离开。"""

_TRANSPORT_ERROR_MODULES: frozenset[str] = frozenset({"aiohttp", "httpx", "websockets"})
"""驱动底层网络库的模块名，这些库抛出的异常视为传输层错误。"""


def _is_transport_error(error: BaseException) -> bool:
    """
    判断异常是否属于传输层错误（超时 / 连接失败 / 驱动底层网络库异常）。

    驱动底层网络库按需安装，不在模块顶层导入，因此按异常所属模块的包名识别；
    其余异常多为调用方式错误，不在此列，原样抛出以免掩盖编程错误。

    Args:
        error (BaseException): 待判断的异常。

    Returns:
        bool: 是否属于传输层错误。
    """
    if isinstance(error, (asyncio.TimeoutError, OSError)):
        return True
    return type(error).__module__.partition(".")[0] in _TRANSPORT_ERROR_MODULES


async def _via_driver(awaitable: Awaitable[_T]) -> _T:
    """
    等待驱动调用完成，并把传输层异常归一为库的 `NetworkException`。

    Args:
        awaitable (Awaitable): 驱动调用返回的 awaitable。

    Returns:
        Any: 驱动调用的结果。

    Raises:
        NetworkException: 驱动底层发生超时 / 连接失败等传输层错误。
    """
    try:
        return await awaitable
    except Exception as e:
        if not _is_transport_error(e):
            raise
        raise NetworkException(0, f"传输层错误（{type(e).__name__}）：{e}") from e


def _to_bytes(content: str | bytes | None) -> bytes:
    """
    把驱动返回的响应内容归一为 `bytes`。

    Args:
        content (str | bytes | None): 驱动返回的内容。

    Returns:
        bytes: 内容的字节形式，`None` 视为空。
    """
    if content is None:
        return b""
    return content.encode("utf-8") if isinstance(content, str) else content


def _to_bili_response(response: Response, url: str) -> BiliAPIResponse:
    """
    把驱动响应转为库的统一响应对象。

    驱动的 `Response` 不带 cookies 属性，需逐条解析 `Set-Cookie`；响应头键统一小写，
    因为库内按 `content-length` 这类小写键查表。

    Args:
        response (Response): 驱动响应。
        url (str): 记入响应的 URL，驱动不提供重定向后的最终 URL。

    Returns:
        BiliAPIResponse: 统一响应对象。
    """
    cookies: dict[str, str] = {}
    set_cookies: list[str] = response.headers.getall("set-cookie", [])
    for header in set_cookies:
        # 每条 Set-Cookie 只有一对 name=value，其后是以分号分隔的属性
        name, sep, value = header.partition(";")[0].partition("=")
        if sep:
            cookies[name.strip()] = value.strip()
    return BiliAPIResponse(
        code=response.status_code,
        headers={key.lower(): value for key, value in response.headers.items()},
        cookies=cookies,
        raw=_to_bytes(response.content),
        url=url,
    )


def _open_uploads(files: dict[str, BiliAPIFile]) -> tuple[dict[str, Any], list[IO[bytes]]]:
    """
    打开待上传文件，组装为驱动 `Request.files` 接受的形式。

    传文件句柄而非整体读入内存；驱动不负责关闭句柄，由调用方在请求结束后关闭。

    Args:
        files (dict[str, BiliAPIFile]): 请求文件。

    Returns:
        tuple[dict, list]: (字段名到 (文件名, 句柄, MIME 类型) 的映射, 已打开的句柄列表)。
    """
    uploads: dict[str, Any] = {}
    opened: list[IO[bytes]] = []
    for key, item in files.items():
        handle = open(item.path, "rb")
        opened.append(handle)
        uploads[key] = (os.path.basename(item.path), handle, item.mime_type)
    return uploads, opened


def _resolve_driver(session: object | None) -> Driver:
    """
    解析承载请求的 NoneBot 驱动。

    Args:
        session (object | None): 显式传入的驱动实例，为 `None` 时取 NoneBot 全局驱动。

    Returns:
        Driver: 驱动实例。

    Raises:
        TypeError: `session` 不为 `None`，但不是 `nonebot.drivers.Driver` 实例。
        ArgsException: 未传入 `session`，且 NoneBot 尚未初始化。
    """
    if session is not None:
        if not isinstance(session, Driver):
            raise TypeError("session 只接受 nonebot.drivers.Driver 实例")
        return session
    try:
        return nonebot.get_driver()
    except ValueError as e:
        raise ArgsException("无法获取 NoneBot 驱动：请先完成 nonebot.init() 再使用 NoneBotClient。") from e


@dataclass
class _DownloadHandle:
    """进行中的流式下载。"""

    stream: AsyncGenerator[Response, None]
    """驱动的流式响应，首个分块在创建时已取走。"""
    first: bytes
    """创建时取到的首个分块，尚未被 `download_chunk` 读走。"""
    content_length: int
    """响应头声明的总字节数，缺失时为 0。"""


@dataclass
class _WsHandle:
    """WebSocket 连接。"""

    stack: AsyncExitStack
    """持有驱动 `websocket()` 上下文的退出栈。"""
    websocket: WebSocket
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    """接收锁：底层库不允许同一连接并发 receive，并发的 `ws_recv` 在此串行。"""
    closed: bool = False
    """`ws_close` 已调用，此后读到的关闭一律视为正常关闭。"""


class NoneBotClient(BiliAPIClient):
    """
    由 NoneBot 驱动承载的请求客户端。

    Note: 驱动对象不属于本客户端，`close()` 只关闭本客户端建立的下载与 WebSocket 连接。
    """

    def __init__(
        self,
        proxy: str = "",
        timeout: float = 0.0,
        verify_ssl: bool = True,
        trust_env: bool = True,
        chunk_size: int = 262144,
        session: object | None = None,
    ) -> None:
        """
        Args:
            proxy (str, optional): 代理地址，空串表示不覆盖驱动默认. Defaults to "".
            timeout (float, optional): 请求超时时间（秒），`<= 0` 表示不限时. Defaults to 0.0.
            verify_ssl (bool, optional): 是否验证 SSL；驱动不支持，不生效. Defaults to True.
            trust_env (bool, optional): 是否读取环境代理；驱动不支持，不生效. Defaults to True.
            chunk_size (int, optional): 流式下载分块大小（字节）. Defaults to 262144.
            session (object, optional): 承载请求的 NoneBot 驱动实例，缺省时取全局驱动. Defaults to None.

        Raises:
            TypeError: `session` 不为 `None`，但不是 `nonebot.drivers.Driver` 实例。
            ArgsException: 未传入 `session`，且 NoneBot 尚未初始化。
        """
        # 驱动须同时具备 HTTPClientMixin 与 WebSocketClientMixin，已由使用方校验，此处只做类型收窄
        self.__driver: _MixedDriver = cast("_MixedDriver", _resolve_driver(session))
        self.__proxy: str | None = proxy or None
        self.__timeout: float = timeout
        self.__chunk_size: int = chunk_size
        self.__warned: set[str] = set()
        self.__downloads: dict[int, _DownloadHandle] = {}
        self.__download_cnt: int = 0
        self.__wss: dict[int, _WsHandle] = {}
        self.__ws_cnt: int = 0
        self.set_verify_ssl(verify_ssl)
        self.set_trust_env(trust_env)

    def __warn_unsupported(self, name: str) -> None:
        """
        就驱动层无对应能力的配置项告警，每个配置项仅告警一次，避免配置静默失效。

        Args:
            name (str): 配置项名称。
        """
        if name not in self.__warned:
            self.__warned.add(name)
            warnings.warn(f"NoneBot 驱动不支持 {name}，该配置不会生效。", UserWarning, stacklevel=3)

    def __timeout_seconds(self) -> float | None:
        """
        把请求超时归一为秒数，`<= 0` 表示不限时（`None`）。

        Returns:
            float | None: 超时秒数，`None` 表示不限时。
        """
        return self.__timeout if self.__timeout > 0 else None

    def __http_timeout(self) -> Timeout:
        """
        构造 HTTP 请求的超时配置。

        不限时时各字段显式置 `None`，否则驱动会回落到底层库的默认超时。

        Returns:
            Timeout: 超时配置。
        """
        seconds = self.__timeout_seconds()
        return Timeout(total=seconds, connect=seconds, read=seconds, close=seconds)

    def __ws_timeout(self) -> Timeout:
        """
        构造 WebSocket 连接的超时配置。

        `read` 固定为 `None`：连接的存活由库自身的心跳判据负责，若透传读超时，
        空闲的连接会被驱动提前断开。

        Returns:
            Timeout: 超时配置。
        """
        seconds = self.__timeout_seconds()
        return Timeout(total=seconds, connect=seconds, read=None, close=seconds)

    @override
    def get_wrapped_session(self) -> Driver:
        """
        获取封装的第三方会话对象

        Note: 与内置客户端不同，返回的是 NoneBot 驱动本身，而非具体的 HTTP 会话。

        Returns:
            Driver: NoneBot 驱动实例。
        """
        return self.__driver

    @override
    def set_proxy(self, proxy: str = "") -> None:
        """
        设置代理地址

        Args:
            proxy (str, optional): 代理地址，空串表示不覆盖驱动默认. Defaults to "".
        """
        self.__proxy = proxy or None

    @override
    def set_timeout(self, timeout: float = 0.0) -> None:
        """
        设置请求超时时间（秒），`<= 0` 表示不限时。

        Args:
            timeout (float, optional): 请求超时时间. Defaults to 0.0.
        """
        self.__timeout = timeout

    @override
    def set_verify_ssl(self, verify_ssl: bool = True) -> None:
        """
        设置是否验证 SSL（驱动不支持，不生效）

        Args:
            verify_ssl (bool, optional): 是否验证 SSL. Defaults to True.
        """
        if not verify_ssl:
            self.__warn_unsupported("verify_ssl")

    @override
    def set_trust_env(self, trust_env: bool = True) -> None:
        """
        设置 `trust_env`（驱动不支持，不生效）

        Args:
            trust_env (bool, optional): 是否读取环境代理. Defaults to True.
        """
        if not trust_env:
            self.__warn_unsupported("trust_env")

    def set_chunk_size(self, chunk_size: int = 262144) -> None:
        """
        设置下载分块大小

        Args:
            chunk_size (int, optional): 下载分块大小（字节）. Defaults to 262144.
        """
        self.__chunk_size = chunk_size

    @override
    async def request(
        self,
        method: str = "",
        url: str = "",
        params: dict[str, Any] | None = None,
        data: dict[str, Any] | str | bytes | None = None,
        files: dict[str, BiliAPIFile] | None = None,
        headers: dict[str, Any] | None = None,
        cookies: dict[str, Any] | None = None,
        allow_redirects: bool = True,
        proxy: str | None = None,
    ) -> BiliAPIResponse:
        """
        进行 HTTP 请求

        Args:
            method (str, optional): 请求方法，空串视为 `GET`. Defaults to "".
            url (str, optional): 请求地址. Defaults to "".
            params (dict | None, optional): 请求参数. Defaults to None（等价于 {}）.
            data (Union[dict, str, bytes] | None, optional): 请求数据，`dict` 按表单发送，`str` / `bytes` 按原始请求体发送. Defaults to None（等价于 {}）.
            files (Dict[str, BiliAPIFile] | None, optional): 请求文件. Defaults to None（等价于 {}）.
            headers (dict | None, optional): 请求头. Defaults to None（等价于 {}）.
            cookies (dict | None, optional): 请求 Cookies，值为 `None` 的键忽略. Defaults to None（等价于 {}）.
            allow_redirects (bool, optional): 是否允许重定向；驱动始终跟随重定向，该参数不生效. Defaults to True.
            proxy (str | None, optional): 本次请求使用的代理地址. Defaults to None.

        Returns:
            BiliAPIResponse: 响应对象

        Raises:
            NotImplementedError: `data` 为 `str` 且 `files` 不为空。
            NetworkException: 传输层错误（超时 / 连接失败）。

        Note: 无需实现 data 为 str 且 files 不为空的情况。
            proxy 为 None 时沿用客户端配置的代理，非 None 时仅本次请求生效。
        """
        if not allow_redirects:
            self.__warn_unsupported("allow_redirects")
        params = {} if params is None else params
        headers = {} if headers is None else headers
        self._log_request(method, url, params, data or {}, files or {}, headers, cookies or {}, allow_redirects)
        content: str | bytes | None = None
        form: dict[str, Any] | None = None
        uploads: dict[str, Any] | None = None
        opened: list[IO[bytes]] = []
        if files:
            if isinstance(data, str):
                raise NotImplementedError("data 为 str 时不支持同时上传 files")
            form = data if isinstance(data, dict) else {}
            uploads, opened = _open_uploads(files)
        elif isinstance(data, str | bytes):
            content = data
        else:
            form = data or None
        # 本次请求显式指定的代理优先，否则沿用客户端配置的代理；空串归一为 None，驱动不接受空串
        effective_proxy = (proxy if proxy is not None else self.__proxy) or None
        try:
            request = Request(
                method=method or "GET",
                url=url,
                params=params or None,
                headers=headers or None,
                cookies={str(key): str(value) for key, value in (cookies or {}).items() if value is not None},
                content=content,
                data=form,
                files=uploads,
                timeout=self.__http_timeout(),
                proxy=effective_proxy,
            )
            response = await _via_driver(self.__driver.request(request))
        finally:
            self._close_request_files(opened)
        bili_response = _to_bili_response(response, str(request.url))
        self._log_response(bili_response)
        return bili_response

    @override
    async def download_create(
        self,
        url: str = "",
        headers: dict[str, Any] | None = None,
    ) -> int:
        """
        开始下载文件

        Args:
            url     (str, optional) : 请求地址. Defaults to "".
            headers (dict | None, optional): 请求头. Defaults to None（等价于 {}）.

        Returns:
            int: 下载编号，用于后续操作。

        Raises:
            NetworkException: 建立下载请求失败。
        """
        headers = {} if headers is None else headers
        self.__download_cnt += 1
        cnt = self.__download_cnt
        request_log.dispatch(
            "DWN_CREATE",
            "开始下载",
            {
                "id": cnt,
                "url": url,
                "headers": headers,
            },
        )
        request = Request(method="GET", url=url, headers=headers, timeout=self.__http_timeout(), proxy=self.__proxy)
        stream = self.__driver.stream_request(request, chunk_size=self.__chunk_size)
        first: Response | None
        try:
            first = await _via_driver(anext(stream))
        except StopAsyncIteration:
            # 空响应体：驱动不产出任何分块
            first = None
        self.__downloads[cnt] = _DownloadHandle(
            stream=stream,
            first=_to_bytes(first.content) if first is not None else b"",
            content_length=int(first.headers.get("content-length") or 0) if first is not None else 0,
        )
        return cnt

    @override
    async def download_chunk(self, cnt: int) -> bytes:
        """
        下载部分文件

        Args:
            cnt    (int): 下载编号

        Returns:
            bytes: 字节；下载已结束或编号不存在时为空字节
        """
        handle = self.__downloads.get(cnt)
        if handle is None:
            return b""
        if handle.first:
            chunk, handle.first = handle.first, b""
        else:
            try:
                chunk = _to_bytes((await _via_driver(anext(handle.stream))).content)
            except StopAsyncIteration:
                return b""
        request_log.dispatch(
            "DWN_PART",
            "收到部分下载数据",
            {"id": cnt, "length": len(chunk)},
        )
        return chunk

    @override
    def download_content_length(self, cnt: int) -> int:
        """
        获取下载总字节数

        Args:
            cnt    (int): 下载编号

        Returns:
            int: 下载总字节数，编号不存在时为 0
        """
        handle = self.__downloads.get(cnt)
        return 0 if handle is None else handle.content_length

    @override
    async def download_close(self, cnt: int) -> None:
        """
        结束下载，重复调用无副作用

        Args:
            cnt    (int): 下载编号
        """
        handle = self.__downloads.pop(cnt, None)
        if handle is None:
            return
        with suppress(Exception):
            await handle.stream.aclose()
        request_log.dispatch(
            "DWN_CLOSE",
            "结束下载",
            {"id": cnt},
        )

    @override
    async def ws_create(
        self, url: str = "", params: dict[str, Any] | None = None, headers: dict[str, Any] | None = None
    ) -> int:
        """
        创建 WebSocket 连接

        Args:
            url (str, optional): WebSocket 地址. Defaults to "".
            params (dict | None, optional): WebSocket 参数. Defaults to None（等价于 {}）.
            headers (dict | None, optional): WebSocket 头. Defaults to None（等价于 {}）.

        Returns:
            int: WebSocket 连接编号，用于后续操作。

        Raises:
            NetworkException: 连接建立失败。
        """
        params = {} if params is None else params
        headers = {} if headers is None else headers
        self.__ws_cnt += 1
        cnt = self.__ws_cnt
        request_log.dispatch(
            "WS_CREATE",
            "开始 WebSocket 连接",
            {
                "id": cnt,
                "url": url,
                "params": params,
                "headers": headers,
            },
        )
        request = Request(
            method="GET",
            url=url,
            params=params or None,
            headers=headers or None,
            timeout=self.__ws_timeout(),
            proxy=self.__proxy,
        )
        stack = AsyncExitStack()
        # 连接需存活到 ws_close，故以退出栈持有驱动的 websocket() 上下文
        websocket = await _via_driver(stack.enter_async_context(self.__driver.websocket(request)))
        self.__wss[cnt] = _WsHandle(stack=stack, websocket=websocket)
        return cnt

    @override
    async def ws_send(self, cnt: int, data: bytes) -> None:
        """
        发送 WebSocket 数据，连接已关闭或编号不存在时静默跳过

        Args:
            cnt (int): WebSocket 连接编号
            data (bytes): WebSocket 数据
        """
        request_log.dispatch(
            "WS_SEND",
            "发送 WebSocket 数据",
            {"id": cnt, "data": data},
        )
        handle = self.__wss.get(cnt)
        if handle is None or handle.closed:
            return
        await _via_driver(handle.websocket.send_bytes(data))

    @override
    async def ws_recv(self, cnt: int) -> tuple[bytes, BiliWsMsgType]:
        """
        接受 WebSocket 数据

        Args:
            cnt (int): WebSocket 连接编号

        Returns:
            Tuple[bytes, BiliWsMsgType]: WebSocket 数据和状态；本端已关闭、对端正常关闭或编号不存在时为
            `(b"", BiliWsMsgType.CLOSED)`

        Raises:
            NetworkException: 对端以非正常关闭码断开（如 1006），由上层决定是否重连。

        Note: 驱动以 `WebSocketClosed` 异常而非返回值表达关闭，关闭码 1000 / 1001 视为正常关闭；
            其余关闭码表明连接异常中断，转为 `NetworkException` 上抛。同一连接上并发的 `ws_recv`
            按到达顺序串行执行。
        """
        handle = self.__wss.get(cnt)
        if handle is None:
            return b"", BiliWsMsgType.CLOSED
        async with handle.lock:
            # 等锁期间连接可能已被 ws_close 关闭
            if handle.closed:
                return b"", BiliWsMsgType.CLOSED
            while True:
                try:
                    message = await _via_driver(handle.websocket.receive())
                except WebSocketClosed as e:
                    if handle.closed or e.code in _NORMAL_CLOSE_CODES:
                        return b"", BiliWsMsgType.CLOSED
                    raise NetworkException(e.code, f"WebSocket 连接异常关闭（code={e.code}）") from e
                except TypeError:
                    # 驱动对 PING / PONG / ERROR 等非数据帧抛 TypeError，跳过后继续等待数据帧
                    continue
                if isinstance(message, str):
                    data, flag = message.encode("utf-8"), BiliWsMsgType.TEXT
                else:
                    data, flag = message, BiliWsMsgType.BINARY
                request_log.dispatch(
                    "WS_RECV",
                    "收到 WebSocket 数据",
                    {"id": cnt, "data": data, "flags": flag.value},
                )
                return data, flag

    @override
    async def ws_close(self, cnt: int) -> None:
        """
        关闭 WebSocket 连接，重复调用无副作用

        Args:
            cnt (int): WebSocket 连接编号
        """
        request_log.dispatch(
            "WS_CLOSE",
            "关闭 WebSocket 请求",
            {"id": cnt},
        )
        handle = self.__wss.pop(cnt, None)
        if handle is None:
            return
        # 先置位再关闭：读循环据此把随后的关闭判定为正常断开，而不是触发重连
        handle.closed = True
        with suppress(Exception):
            await handle.websocket.close(1000, "")
        with suppress(Exception):
            await handle.stack.aclose()

    @override
    async def close(self) -> None:
        """
        关闭请求客户端，即关闭全部下载与 WebSocket 连接；驱动对象不属于本客户端，不会被关闭
        """
        for cnt in list(self.__downloads):
            await self.download_close(cnt)
        for cnt in list(self.__wss):
            await self.ws_close(cnt)
