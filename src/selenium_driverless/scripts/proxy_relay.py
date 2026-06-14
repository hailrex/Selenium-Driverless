# Licensed under the license provided at LICENSE.md
#
# Local upstream-proxy relay.
#
# Chrome 142+ removed the ``--load-extension`` command-line switch
# (https://github.com/seleniumbase/SeleniumBase/issues/4053), which broke the
# extension-based proxy-authentication used by selenium-driverless.
#
# This module provides an extension-free alternative: a small local proxy that
# Chrome connects to as a plain (non-authenticated) proxy via
# ``--proxy-server=127.0.0.1:<port>``. The relay forwards every connection to
# the real (upstream) proxy and injects the ``Proxy-Authorization`` header, so
# authentication happens transparently. Works for both HTTP and HTTPS
# (``CONNECT``) on any Chrome/Chromium version.

import asyncio
import base64
import typing
from urllib.parse import urlparse, unquote


def parse_proxy(proxy: str) -> typing.Dict[str, typing.Optional[str]]:
    """parse a proxy string into its components.

    Supports both formats:

    - URL form: ``scheme://user:pass@host:port`` (scheme & creds optional)
    - colon form: ``host:port:user:pass`` or ``host:port``

    :param proxy: the proxy string
    :returns: dict with keys ``scheme``, ``host``, ``port``, ``username``, ``password``
    """
    proxy = proxy.strip()
    scheme = "http"
    username = password = None

    if "://" in proxy:
        # URL form
        parsed = urlparse(proxy)
        scheme = (parsed.scheme or "http").lower()
        host = parsed.hostname
        port = parsed.port
        username = unquote(parsed.username) if parsed.username else None
        password = unquote(parsed.password) if parsed.password else None
    elif "@" in proxy:
        # user:pass@host:port without scheme
        creds, hostport = proxy.rsplit("@", 1)
        if ":" in creds:
            username, password = creds.split(":", 1)
        else:
            username = creds
        host, _, port = hostport.partition(":")
        port = int(port) if port else None
    else:
        parts = proxy.split(":")
        if len(parts) == 4:
            # host:port:user:pass
            host, port, username, password = parts
            port = int(port)
        elif len(parts) == 2:
            host, port = parts
            port = int(port)
        elif len(parts) == 1:
            host = parts[0]
            port = None
        else:
            raise ValueError(f"can't parse proxy {proxy!r}")

    if port is not None:
        port = int(port)
    return {"scheme": scheme, "host": host, "port": port,
            "username": username, "password": password}


class UpstreamProxyRelay:
    """A local relay that adds authentication to an upstream proxy.

    Chrome connects to this relay as a plain proxy (no auth). The relay forwards
    each request/tunnel to the upstream proxy with a ``Proxy-Authorization``
    header injected.
    """

    def __init__(self, upstream_host: str, upstream_port: int,
                 username: str = None, password: str = None,
                 bind_host: str = "127.0.0.1", bind_port: int = 0) -> None:
        self._up_host = upstream_host
        self._up_port = int(upstream_port)
        self._bind_host = bind_host
        self._bind_port = bind_port
        self._server: typing.Optional[asyncio.AbstractServer] = None
        self._conns: "typing.Set[asyncio.Task]" = set()
        self.host = bind_host
        self.port: typing.Optional[int] = None

        if username is not None or password is not None:
            raw = f"{username or ''}:{password or ''}".encode("utf-8")
            token = base64.b64encode(raw).decode("ascii")
            self._auth_line = f"Proxy-Authorization: Basic {token}\r\n".encode("ascii")
        else:
            self._auth_line = b""

    async def start(self) -> "UpstreamProxyRelay":
        """start listening; sets :attr:`port` to the bound port"""
        self._server = await asyncio.start_server(
            self._handle_client, self._bind_host, self._bind_port)
        sock = self._server.sockets[0]
        self.port = sock.getsockname()[1]
        return self

    async def close(self) -> None:
        """stop the relay and tear down any in-flight connections"""
        server = self._server
        self._server = None
        if server is not None:
            server.close()
        # cancel still-open client connections FIRST. On Python 3.12.6+,
        # ``Server.wait_closed()`` blocks until every live connection (e.g. an
        # open CONNECT tunnel) is gone, so these must be torn down before waiting.
        tasks = list(self._conns)
        self._conns.clear()
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        if server is not None:
            try:
                await server.wait_closed()
            except Exception:
                pass

    @property
    def proxy_arg(self) -> str:
        """the value for ``--proxy-server=`` pointing at this relay"""
        return f"{self.host}:{self.port}"

    async def _handle_client(self, client_reader: asyncio.StreamReader,
                             client_writer: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        self._conns.add(task)
        try:
            await self._relay(client_reader, client_writer)
        except asyncio.CancelledError:
            self._safe_close(client_writer)
        finally:
            self._conns.discard(task)

    async def _relay(self, client_reader: asyncio.StreamReader,
                     client_writer: asyncio.StreamWriter) -> None:
        up_writer = None
        try:
            # read the first request header block (request-line + headers)
            header = await client_reader.readuntil(b"\r\n\r\n")
        except (asyncio.IncompleteReadError, asyncio.LimitOverrunError, ConnectionError):
            self._safe_close(client_writer)
            return

        # inject Proxy-Authorization right after the request line
        if self._auth_line and b"proxy-authorization:" not in header.lower():
            line_end = header.find(b"\r\n") + 2
            header = header[:line_end] + self._auth_line + header[line_end:]

        try:
            up_reader, up_writer = await asyncio.open_connection(self._up_host, self._up_port)
        except (ConnectionError, OSError):
            try:
                client_writer.write(b"HTTP/1.1 502 Bad Gateway\r\n\r\n")
                await client_writer.drain()
            except Exception:
                pass
            self._safe_close(client_writer)
            return

        up_writer.write(header)
        try:
            await up_writer.drain()
        except Exception:
            self._safe_close(client_writer)
            self._safe_close(up_writer)
            return

        # splice both directions until either side closes
        await asyncio.gather(
            self._pipe(client_reader, up_writer),
            self._pipe(up_reader, client_writer),
            return_exceptions=True,
        )
        self._safe_close(client_writer)
        self._safe_close(up_writer)

    @staticmethod
    async def _pipe(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            while True:
                data = await reader.read(65536)
                if not data:
                    break
                writer.write(data)
                await writer.drain()
        except (ConnectionError, asyncio.IncompleteReadError, OSError):
            pass
        finally:
            try:
                if writer.can_write_eof():
                    writer.write_eof()
            except Exception:
                pass

    @staticmethod
    def _safe_close(writer: asyncio.StreamWriter) -> None:
        try:
            writer.close()
        except Exception:
            pass
