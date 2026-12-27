"""Pure-stdlib, read-only Hyperliquid transport for the Termux paper fund."""
import base64
import hashlib
import json
import os
import socket
import ssl
import struct
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"
HOST = "api.hyperliquid.xyz"
MAINNET_API_URL = "https://" + HOST
GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
READ_TYPES = frozenset({
    "metaAndAssetCtxs", "perpDexs", "candleSnapshot", "recentTrades", "userFillsByTime",
})


def tls_context():
    ctx = ssl.create_default_context()
    if not ctx.get_ca_certs():
        prefix = os.environ.get("PREFIX", "/data/data/com.termux/files/usr")
        for candidate in (
            os.path.join(prefix, "etc", "tls", "cert.pem"),
            "/data/data/com.termux/files/usr/etc/tls/cert.pem",
            "/etc/ssl/certs/ca-certificates.crt",
        ):
            if os.path.isfile(candidate):
                ctx.load_verify_locations(cafile=candidate)
                break
    return ctx


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise RuntimeError("Redirects are not permitted for read-only Info requests")


class ReadOnlyInfo:
    def __init__(self, base_url=MAINNET_API_URL, skip_ws=True, timeout=15):
        if base_url != MAINNET_API_URL:
            raise RuntimeError("Only the public Hyperliquid mainnet Info API is permitted")
        self.timeout = timeout
        self.opener = urllib.request.build_opener(
            NoRedirect(), urllib.request.HTTPSHandler(context=tls_context())
        )

    def post(self, url_path, payload=None):
        if url_path != "/info":
            raise RuntimeError("Only /info requests are permitted")
        if not isinstance(payload, dict) or payload.get("type") not in READ_TYPES:
            raise RuntimeError("Only public market-data Info requests are permitted")
        req = urllib.request.Request(
            MAINNET_API_URL + "/info",
            data=json.dumps(payload, allow_nan=False).encode("utf-8"),
            headers={
                "Content-Type": "application/json",
                "Accept": "application/json",
                "User-Agent": "hl-paper-fund-termux/1.0",
            },
            method="POST",
        )
        with self.opener.open(req, timeout=self.timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))

    def meta_and_asset_ctxs(self):
        return self.post("/info", {"type": "metaAndAssetCtxs"})

    def perp_dexs(self):
        return self.post("/info", {"type": "perpDexs"})


class WebSocketApp:
    """Minimal RFC 6455 client limited to public trade subscriptions and pings."""

    def __init__(self, url, on_open=None, on_message=None, on_close=None, on_error=None):
        if url != "wss://api.hyperliquid.xyz/ws":
            raise RuntimeError("Only the public Hyperliquid websocket is permitted")
        self.on_open = on_open
        self.on_message = on_message
        self.on_close = on_close
        self.on_error = on_error
        self.sock = None
        self.closed = threading.Event()
        self.send_lock = threading.Lock()
        self.buffer = bytearray()
        self.last_pong = time.monotonic()
        self.ping_sent = None

    def _connect(self):
        raw = None
        proxy = urllib.request.getproxies().get("https")
        try:
            if proxy and not urllib.request.proxy_bypass(HOST):
                p = urllib.parse.urlsplit(proxy if "://" in proxy else "http://" + proxy)
                if p.scheme != "http" or not p.hostname:
                    raise RuntimeError("Unsupported HTTPS proxy for websocket")
                raw = socket.create_connection((p.hostname, p.port or 80), timeout=15)
                headers = f"CONNECT {HOST}:443 HTTP/1.1\r\nHost: {HOST}:443\r\n"
                if p.username is not None:
                    auth = urllib.parse.unquote(p.username) + ":" + urllib.parse.unquote(p.password or "")
                    headers += "Proxy-Authorization: Basic " + base64.b64encode(auth.encode()).decode() + "\r\n"
                raw.sendall((headers + "\r\n").encode("ascii"))
                response = bytearray()
                while b"\r\n\r\n" not in response:
                    chunk = raw.recv(1)
                    if not chunk:
                        raise ConnectionError("Proxy closed during websocket connection")
                    response.extend(chunk)
                    if len(response) > 65536:
                        raise ConnectionError("Proxy response headers too large")
                status = bytes(response).split(b"\r\n", 1)[0].split()
                if len(status) < 2 or status[1] != b"200":
                    raise ConnectionError("Proxy refused websocket connection")
            else:
                raw = socket.create_connection((HOST, 443), timeout=15)
            raw.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
            self.sock = tls_context().wrap_socket(raw, server_hostname=HOST)
            raw = None
            key = base64.b64encode(os.urandom(16)).decode("ascii")
            request = (
                f"GET /ws HTTP/1.1\r\n"
                f"Host: {HOST}\r\n"
                "Upgrade: websocket\r\n"
                "Connection: Upgrade\r\n"
                f"Sec-WebSocket-Key: {key}\r\n"
                "Sec-WebSocket-Version: 13\r\n"
                "User-Agent: hl-paper-fund-termux/1.0\r\n\r\n"
            )
            self.sock.sendall(request.encode("ascii"))
            deadline = time.monotonic() + 15
            while b"\r\n\r\n" not in self.buffer:
                if self.closed.is_set():
                    raise ConnectionError("Websocket closed during handshake")
                if time.monotonic() > deadline:
                    raise TimeoutError("Websocket handshake timed out")
                chunk = self.sock.recv(4096)
                if not chunk:
                    raise ConnectionError("Server closed during websocket handshake")
                self.buffer.extend(chunk)
                if len(self.buffer) > 1024 * 1024:
                    raise ConnectionError("Websocket handshake response too large")
            header, rest = bytes(self.buffer).split(b"\r\n\r\n", 1)
            self.buffer = bytearray(rest)
            lines = header.decode("iso-8859-1").split("\r\n")
            status = lines[0].split()
            if len(status) < 2 or status[1] != "101":
                raise ConnectionError("Websocket upgrade failed: " + lines[0])
            fields = {}
            for line in lines[1:]:
                if ":" in line:
                    k, v = line.split(":", 1)
                    fields[k.strip().lower()] = v.strip()
            expected = base64.b64encode(hashlib.sha1((key + GUID).encode("ascii")).digest()).decode("ascii")
            if fields.get("sec-websocket-accept") != expected:
                raise ConnectionError("Invalid websocket handshake signature")
            if fields.get("upgrade", "").lower() != "websocket":
                raise ConnectionError("Invalid websocket upgrade header")
            if "upgrade" not in [x.strip().lower() for x in fields.get("connection", "").split(",")]:
                raise ConnectionError("Invalid websocket connection header")
            if fields.get("sec-websocket-extensions"):
                raise ConnectionError("Unexpected websocket extension")
            self.sock.settimeout(1.0)
        except BaseException:
            if raw is not None:
                raw.close()
            raise

    def _frame(self, opcode, payload=b""):
        with self.send_lock:
            sock = self.sock
            if sock is None:
                raise ConnectionError("Websocket is not connected")
            if self.closed.is_set() and opcode != 8:
                raise ConnectionError("Websocket is closed")
            n = len(payload)
            first = 0x80 | opcode
            if n < 126:
                header = bytes((first, 0x80 | n))
            elif n <= 65535:
                header = bytes((first, 0x80 | 126)) + struct.pack("!H", n)
            else:
                header = bytes((first, 0x80 | 127)) + struct.pack("!Q", n)
            mask = os.urandom(4)
            masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
            sock.sendall(header + mask + masked)

    def send(self, data):
        msg = json.loads(data)
        if not isinstance(msg, dict):
            raise RuntimeError("Invalid websocket message")
        if msg == {"method": "ping"}:
            pass
        elif (
            set(msg) == {"method", "subscription"}
            and msg["method"] == "subscribe"
            and isinstance(msg["subscription"], dict)
            and set(msg["subscription"]) == {"type", "coin"}
            and msg["subscription"]["type"] == "trades"
            and isinstance(msg["subscription"]["coin"], str)
        ):
            pass
        else:
            raise RuntimeError("Only public trade subscriptions and pings are permitted")
        self._frame(1, data.encode("utf-8"))

    def close(self):
        if self.closed.is_set():
            return
        self.closed.set()
        sock = self.sock
        if sock is not None:
            # Interrupt the reader without waiting on a potentially blocked sender.
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def _parse(self):
        b = self.buffer
        if len(b) < 2:
            return None
        b0, b1 = b[0], b[1]
        if b0 & 0x70:
            raise ConnectionError("Unexpected websocket reserved bits")
        fin = bool(b0 & 0x80)
        opcode = b0 & 0x0F
        if b1 & 0x80:
            raise ConnectionError("Unexpected masked server frame")
        n = b1 & 0x7F
        offset = 2
        if n == 126:
            if len(b) < 4:
                return None
            n = struct.unpack("!H", b[2:4])[0]
            offset = 4
        elif n == 127:
            if len(b) < 10:
                return None
            n = struct.unpack("!Q", b[2:10])[0]
            offset = 10
        if n > 16 * 1024 * 1024:
            raise ConnectionError("Websocket frame too large")
        if opcode >= 8 and (not fin or n > 125):
            raise ConnectionError("Invalid websocket control frame")
        if len(b) < offset + n:
            return None
        payload = bytes(b[offset:offset + n])
        del b[:offset + n]
        return fin, opcode, payload

    def run_forever(self, ping_interval=20, ping_timeout=10):
        fragments = bytearray()
        fragment_opcode = None
        try:
            if self.closed.is_set():
                return
            self._connect()
            if self.closed.is_set():
                return
            if self.on_open:
                self.on_open(self)
            last_ping = time.monotonic()
            pending_ping = None
            while not self.closed.is_set():
                now = time.monotonic()
                if pending_ping is not None and now - pending_ping > ping_timeout:
                    raise TimeoutError("Websocket ping timed out")
                if pending_ping is None and now - last_ping >= ping_interval:
                    token = os.urandom(8)
                    self._frame(9, token)
                    pending_ping = now
                    last_ping = now

                frame = self._parse()
                if frame is None:
                    try:
                        chunk = self.sock.recv(65536)
                    except (socket.timeout, TimeoutError):
                        continue
                    if not chunk:
                        if self.closed.is_set():
                            break
                        raise ConnectionError("Websocket server disconnected")
                    self.buffer.extend(chunk)
                    continue

                fin, opcode, payload = frame
                if opcode == 8:
                    try:
                        self._frame(8, payload[:125])
                    except OSError:
                        pass
                    break
                if opcode == 9:
                    self._frame(10, payload)
                    continue
                if opcode == 10:
                    pending_ping = None
                    continue
                if opcode in (1, 2):
                    if fragment_opcode is not None:
                        raise ConnectionError("Unexpected websocket data frame")
                    fragment_opcode = opcode
                    fragments = bytearray(payload)
                elif opcode == 0:
                    if fragment_opcode is None:
                        raise ConnectionError("Unexpected websocket continuation frame")
                    fragments.extend(payload)
                else:
                    raise ConnectionError("Unknown websocket opcode")
                if len(fragments) > 16 * 1024 * 1024:
                    raise ConnectionError("Websocket message too large")
                if fin:
                    message = bytes(fragments).decode("utf-8")
                    fragments = bytearray()
                    fragment_opcode = None
                    if self.on_message:
                        self.on_message(self, message)
        except Exception as e:
            if not self.closed.is_set() and self.on_error:
                self.on_error(self, e)
        finally:
            self.closed.set()
            with self.send_lock:
                if self.sock is not None:
                    try:
                        self.sock.close()
                    except OSError:
                        pass
                    self.sock = None
            if self.on_close:
                self.on_close(self)
