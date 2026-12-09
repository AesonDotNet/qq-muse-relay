#!/usr/bin/env python3
"""QQ official-bot front for the front server: receive + send ONLY, never replies.

Runs as qq-front.service on an always-on server with a fixed egress IP
(the QQ Open Platform IP allowlist). Network access is isolated in the
transport layer so the core is unit-tested offline with fakes.

Flow (official bot API, WebSocket mode):
  1. POST https://bots.qq.com/app/getAppAccessToken
     {appId, clientSecret} -> {access_token, expires_in}
  2. GET  https://api.sgroup.qq.com/gateway
     (Authorization: QQBot <token>) -> {url: wss://...}
  3. WebSocket: op10 Hello -> op2 Identify
     {token: "QQBot <token>", intents: 1<<25, shard: [0, 1]}
     intents bit 25 = GROUP_AND_C2C_EVENT: GROUP_AT_MESSAGE_CREATE
     (group messages that @ the bot) + C2C_MESSAGE_CREATE (DMs).
  4. op1 heartbeats with the last dispatch seq; op0 READY carries
     session_id, kept (with seq) for op6 Resume after a drop.
     Reconnect: exponential backoff; resume first, fresh identify
     when the gateway rejects resume (op9 / close).
  5. Message dispatches are enqueued into the SAME inbox format as
     every channel front (channel="qq"). The cursor concept does not
     exist here — the durability point is the enqueue itself, and
     QQ redelivery is bounded by the platform, so enqueue is done
     synchronously in the dispatch handler before any further frame
     is processed.
  6. Replies arrive as outbox files (pushed by the Muse side) and
     are sent as PASSIVE replies using the original msg_id:
       group: POST /v2/groups/{group_openid}/messages
       c2c:   POST /v2/users/{user_openid}/messages
     text {content, msg_type 0}, markdown {markdown, msg_type 2, only
     with QQ_MARKDOWN=1}, media {media.file_info, msg_type 7} after an
     upload to .../files (file_data, srv_send_msg=false); every
     message carries msg_id + a msg_seq from the persistent SeqLedger.
     Windows: C2C 60 min, group 5 min; at most MAX_REPLIES_PER_MSG
     messages per msg_id, checked before anything is sent. An expired
     window / exhausted budget is a terminal failure, filed to
     outbox/failed/, never retried blindly and never silently upgraded
     to a proactive message (different permission + quota).
  7. Liveness: gateway and outbox run in worker threads that report
     progress; the main thread pings the systemd watchdog
     (WATCHDOG=1) and exits (-> Restart=on-failure) when a thread dies
     or stalls. State: $FRONT_HOME/state/qq-front-health.json.

Secrets: AppID/AppSecret come from a 0600 env file (path from
QQ_BOT_ENV_FILE, default ~/messaging-front/qq-bot.env). The loader
REFUSES a file readable by group/other. Values are never logged,
never written to inbox/outbox files, and error messages name keys,
never values.
"""
import base64
import hashlib
import json
import os
import socket
import ssl
import stat
import struct
import sys
import threading
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import relay_common as rc  # noqa: E402

TOKEN_URL = "https://bots.qq.com/app/getAppAccessToken"
API_BASE = "https://api.sgroup.qq.com"
INTENTS_GROUP_C2C = 1 << 25
# Passive-reply windows per scene (official docs: C2C 60 min, group
# 5 min). QQ_REPLY_WINDOW_SECS, if set, still overrides both (legacy).
_LEGACY_WINDOW = os.environ.get("QQ_REPLY_WINDOW_SECS")
REPLY_WINDOW_C2C_SECS = float(os.environ.get("QQ_REPLY_WINDOW_C2C_SECS",
                                             "3600"))
REPLY_WINDOW_GROUP_SECS = float(os.environ.get("QQ_REPLY_WINDOW_GROUP_SECS",
                                               "300"))
# The window is measured from our enqueue (a few seconds after the
# platform's own timestamp): keep a small safety margin.
REPLY_WINDOW_MARGIN_SECS = 15.0
# Passive replies per msg_id. Official docs say 5, some docs/SDKs say
# 4 — default to the conservative 4.
MAX_REPLIES_PER_MSG = int(os.environ.get("QQ_MAX_REPLIES_PER_MSG", "4"))
# Long texts are split into several messages of at most this length.
TEXT_CHUNK_CHARS = int(os.environ.get("QQ_TEXT_CHUNK_CHARS", "1800"))
# Native markdown (msg_type 2) needs a platform permission; off by
# default, markdown bubbles are then sent as plain text.
MARKDOWN_ENABLED = os.environ.get("QQ_MARKDOWN", "0") == "1"
FRONT_HOME = os.environ.get(
    "FRONT_HOME", os.path.expanduser("~/messaging-front"))
INBOX_DIR = os.path.join(FRONT_HOME, "inbox")
OUTBOX_DIR = os.path.join(FRONT_HOME, "outbox")
STATE_DIR = os.path.join(FRONT_HOME, "state")
SEQ_LEDGER_PATH = os.path.join(STATE_DIR, "qq-msg-seq.json")
HEALTH_PATH = os.path.join(STATE_DIR, "qq-front-health.json")
# Inbound attachments are downloaded here so bursts carry an the front server
# path, (CONTRACT: media[].path on the front server).
MEDIA_DIR = os.path.join(FRONT_HOME, "media", "qq")
MEDIA_MAX_BYTES = int(os.environ.get("QQ_MEDIA_MAX_BYTES",
                                     str(20 * 1024 * 1024)))
# Inbound downloads only from QQ's own CDNs (host == or ends with
# "." + one of these), https on 443, every redirect hop re-checked.
MEDIA_HOSTS = tuple(
    h.strip().lower().lstrip(".") for h in os.environ.get(
        "QQ_MEDIA_HOSTS", "qq.com,qq.com.cn,qpic.cn,qlogo.cn,gtimg.cn"
    ).split(",") if h.strip())
# Outbound media: the front uploads ONLY files under these dirs (Muse
# pushes its files to outbox-media/ with send_reply.py), never an
# arbitrary path named in an outbox file.
OUTBOX_MEDIA_DIR = os.path.join(FRONT_HOME, "outbox-media")
UPLOAD_ROOTS = (OUTBOX_MEDIA_DIR, MEDIA_DIR)
UPLOAD_MAX_BYTES = int(os.environ.get("QQ_UPLOAD_MAX_BYTES",
                                      str(10 * 1024 * 1024)))
MEDIA_FILE_TYPES = {"image": 1, "video": 2, "file": 4}  # 4: not yet open
# Liveness: the process exits (systemd restarts it) when a worker
# thread dies or stops making progress for this long.
GATEWAY_STALL_SECS = float(os.environ.get("QQ_GATEWAY_STALL_SECS", "180"))
OUTBOX_STALL_SECS = float(os.environ.get("QQ_OUTBOX_STALL_SECS", "900"))
HEALTH_INTERVAL_SECS = 10.0
OUTBOX_MEDIA_KEEP_DAYS = float(os.environ.get("QQ_OUTBOX_MEDIA_KEEP_DAYS",
                                              "7"))
# Optional sender allowlist (comma-separated openids). Unset/empty =
# accept everyone (the worker then enforces the owner rule, as before).
ALLOWED_OPENIDS = frozenset(
    s.strip() for s in os.environ.get("QQ_ALLOWED_OPENIDS", "").split(",")
    if s.strip())


def log(msg):
    """Journal line; flushed so ordering survives a block-buffered pipe."""
    print(msg, flush=True)


# --------------------------------------------------------------------------
# Credentials
# --------------------------------------------------------------------------

class CredentialError(RuntimeError):
    pass


def load_env_file(path):
    """Parse a KEY=VALUE env file, enforcing 0600-or-stricter perms.

    Returns a dict. Raises CredentialError naming the problem but
    never any value.
    """
    st = os.stat(path)  # FileNotFoundError propagates, names path only
    if st.st_mode & 0o077:
        raise CredentialError(
            f"{path}: permissions {oct(st.st_mode & 0o777)} are too "
            "open for a credential file; chmod 600 it")
    out = {}
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            if "=" not in line:
                raise CredentialError(f"{path}: malformed line (no '=')")
            k, v = line.split("=", 1)
            out[k.strip()] = v.strip().strip('"').strip("'")
    return out


def load_credentials(path=None):
    path = path or os.environ.get(
        "QQ_BOT_ENV_FILE", os.path.join(FRONT_HOME, "qq-bot.env"))
    env = load_env_file(path)
    app_id = env.get("QQ_APP_ID", "")
    secret = env.get("QQ_APP_SECRET", "")
    if not app_id or not secret:
        raise CredentialError(
            f"{path}: QQ_APP_ID / QQ_APP_SECRET missing or empty")
    return app_id, secret


# --------------------------------------------------------------------------
# Transport layer (the ONLY part that touches the real network)
# --------------------------------------------------------------------------

class HttpError(RuntimeError):
    """HTTP-level failure; .status is the HTTP code (None = network)."""

    def __init__(self, msg, status=None):
        super().__init__(msg)
        self.status = status


class HttpTransport:
    """JSON-over-HTTPS via urllib. Methods return parsed JSON dicts
    and raise HttpError (a RuntimeError) carrying the HTTP status on
    failure. The access token is passed per call and never stored or
    logged here."""

    def __init__(self, timeout=30, opener=None):
        self.timeout = timeout
        self._opener = opener or urllib.request.build_opener()

    def _call(self, method, url, body=None, token=None):
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(url, data=data, method=method)
        req.add_header("Content-Type", "application/json")
        if token:
            req.add_header("Authorization", f"QQBot {token}")
        try:
            with self._opener.open(req, timeout=self.timeout) as resp:
                return json.loads(resp.read().decode("utf-8") or "{}")
        except urllib.error.HTTPError as e:
            # Body may carry a platform error code/message; it never
            # carries our secret. Truncate hard anyway.
            detail = e.read().decode("utf-8", "replace")[:200]
            raise HttpError(f"HTTP {e.code} from {url}: {detail}",
                            status=e.code)
        except urllib.error.URLError as e:
            raise HttpError(f"network error calling {url}: {e.reason}")

    def post_json(self, url, body, token=None):
        return self._call("POST", url, body=body, token=token)

    def get_json(self, url, token=None):
        return self._call("GET", url, token=token)


class StdlibWebSocket:
    """Minimal RFC 6455 client over ssl/socket — stdlib only.

    Supports exactly what the QQ gateway needs: text frames, ping ->
    pong, close, fragmented-message reassembly. Client frames are
    masked as the RFC requires. NOT a general-purpose ws library.
    """

    def __init__(self, url, timeout=40):
        if not url.startswith("wss://"):
            raise ValueError("gateway url must be wss://")
        hostport, _, path = url[6:].partition("/")
        host, _, port = hostport.partition(":")
        self._timeout = timeout
        self._sock = ssl.create_default_context().wrap_socket(
            socket.create_connection((host, int(port or 443)),
                                     timeout=timeout),
            server_hostname=host)
        self._sock.settimeout(timeout)
        self._buf = b""
        self._frag = []  # text fragments of a message still being received
        key = base64.b64encode(os.urandom(16)).decode()
        req = (f"GET /{path} HTTP/1.1\r\nHost: {hostport}\r\n"
               "Upgrade: websocket\r\nConnection: Upgrade\r\n"
               f"Sec-WebSocket-Key: {key}\r\n"
               "Sec-WebSocket-Version: 13\r\n\r\n")
        self._sock.sendall(req.encode())
        resp = self._read_until(b"\r\n\r\n").decode("latin1")
        if " 101 " not in resp.split("\r\n", 1)[0]:
            raise RuntimeError(f"websocket upgrade refused: "
                               f"{resp.splitlines()[0] if resp else 'empty'}")
        expect = base64.b64encode(hashlib.sha1(
            (key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11")
            .encode()).digest()).decode()
        if expect not in resp:
            raise RuntimeError("websocket upgrade: bad Sec-WebSocket-Accept")

    def _read_until(self, marker):
        while marker not in self._buf:
            chunk = self._sock.recv(4096)
            if not chunk:
                raise ConnectionError("socket closed during handshake")
            self._buf += chunk
        head, _, rest = self._buf.partition(marker)
        self._buf = rest
        return head + marker

    def send_text(self, text):
        payload = text.encode("utf-8")
        mask = os.urandom(4)
        n = len(payload)
        if n < 126:
            head = bytes([0x81, 0x80 | n])
        elif n < 65536:
            head = bytes([0x81, 0xFE]) + struct.pack(">H", n)
        else:
            head = bytes([0x81, 0xFF]) + struct.pack(">Q", n)
        masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        # recv_text may have shrunk the socket timeout; sends always
        # get the full timeout.
        self._sock.settimeout(self._timeout)
        self._sock.sendall(head + mask + masked)

    def _send_control(self, opcode, payload=b""):
        mask = os.urandom(4)
        masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        self._sock.settimeout(self._timeout)
        self._sock.sendall(bytes([0x80 | opcode, 0x80 | len(payload)])
                           + mask + masked)

    def _try_parse_frame(self):
        """Pop one complete frame off the buffer: (fin, opcode, payload),
        or None when the buffer does not hold a whole frame yet. Never
        consumes a partial frame, so a read timeout cannot desync the
        stream."""
        buf = self._buf
        if len(buf) < 2:
            return None
        b0, b1 = buf[0], buf[1]
        ln = b1 & 0x7F
        pos = 2
        if ln == 126:
            if len(buf) < 4:
                return None
            ln = struct.unpack(">H", buf[2:4])[0]
            pos = 4
        elif ln == 127:
            if len(buf) < 10:
                return None
            ln = struct.unpack(">Q", buf[2:10])[0]
            pos = 10
        mask = None
        if b1 & 0x80:
            if len(buf) < pos + 4:
                return None
            mask = buf[pos:pos + 4]
            pos += 4
        if len(buf) < pos + ln:
            return None
        payload = buf[pos:pos + ln]
        if mask is not None:
            payload = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        self._buf = buf[pos + ln:]
        return b0 & 0x80, b0 & 0x0F, payload

    def recv_text(self, timeout=None):
        """Return the next complete text message; auto-pongs pings.

        timeout=None: block, and let the socket's default timeout
        raise (handshake/legacy behaviour). timeout=N: return None if
        no complete message arrives within N seconds — partial frames
        stay buffered for the next call. This is what lets the session
        loop wake up to send heartbeats on an idle connection.
        """
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            frame = self._try_parse_frame()
            if frame is not None:
                fin, opcode, raw = frame
                if opcode == 0x9:  # ping
                    self._send_control(0xA, raw)
                    continue
                if opcode == 0x8:
                    raise ConnectionError("websocket closed by server")
                if opcode in (0x1, 0x0):
                    self._frag.append(raw)
                    if fin:
                        data, self._frag = b"".join(self._frag), []
                        return data.decode("utf-8")
                continue  # pong / other control frames: ignore
            if deadline is None:
                self._sock.settimeout(self._timeout)
            else:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return None
                self._sock.settimeout(remaining)
            try:
                chunk = self._sock.recv(65536)
            except TimeoutError:  # socket.timeout is an alias (3.10+)
                if deadline is None:
                    raise
                return None
            if not chunk:
                raise ConnectionError("socket closed mid-frame")
            self._buf += chunk

    def close(self):
        try:
            self._send_control(0x8)
        except Exception:
            pass
        try:
            self._sock.close()
        except Exception:
            pass


def ws_connect(url):
    return StdlibWebSocket(url)


# --------------------------------------------------------------------------
# Core logic (transport-injected, offline-testable)
# --------------------------------------------------------------------------

class TokenManager:
    def __init__(self, http, app_id, secret, clock=time.time):
        self.http = http
        self.app_id = app_id
        self._secret = secret
        self.clock = clock
        self._token = None
        self._expires_at = 0

    def get(self):
        if self._token and self.clock() < self._expires_at - 60:
            return self._token
        data = self.http.post_json(
            TOKEN_URL, {"appId": self.app_id, "clientSecret": self._secret})
        token = data.get("access_token")
        if not token:
            raise RuntimeError("token endpoint returned no access_token")
        self._token = token
        self._expires_at = self.clock() + float(data.get("expires_in", 7200))
        return token

    def invalidate(self):
        self._token = None
        self._expires_at = 0


def _attachment_kind(content_type, filename):
    ct = (content_type or "").lower()
    for kind in ("image", "video"):
        if ct.startswith(kind):
            return kind
    if ct.startswith("audio") or ct == "voice" or \
            (filename or "").lower().endswith((".silk", ".amr")):
        return "voice"
    return "file"


def _attachment_url(url):
    url = (url or "").strip()
    if url.startswith("http://"):
        url = "https://" + url[len("http://"):]  # QQ CDNs all serve TLS
    elif url and not url.startswith("https://"):
        url = "https://" + url  # QQ often omits the scheme
    return url


def media_url_allowed(url, hosts=None):
    """True only for https://<QQ CDN host>[:443]/... with no userinfo.
    Blocks the download path from being pointed at arbitrary hosts
    (internal addresses, attacker servers) by a crafted event."""
    hosts = MEDIA_HOSTS if hosts is None else hosts
    try:
        p = urllib.parse.urlsplit(url)
        port = p.port
    except ValueError:
        return False
    host = (p.hostname or "").rstrip(".").lower()
    if p.scheme != "https" or not host or p.username or p.password:
        return False
    if port not in (None, 443):
        return False
    return any(host == h or host.endswith("." + h) for h in hosts)


class _CheckedRedirect(urllib.request.HTTPRedirectHandler):
    """Re-validate every redirect hop against the CDN allowlist."""
    max_redirections = 3

    def __init__(self, hosts):
        super().__init__()
        self.hosts = hosts

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        if not media_url_allowed(newurl, self.hosts):
            host = urllib.parse.urlsplit(newurl).hostname
            raise ValueError(f"redirect to disallowed host {host!r}")
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def download_attachment(url, dest_path, max_bytes=None, timeout=15,
                        hosts=None, opener=None):
    """Stream one attachment to dest_path (tmp + rename), size-capped.
    Only QQ CDN hosts (MEDIA_HOSTS) are fetched, on every redirect hop.
    Returns dest_path. Raises on any failure; never leaves a partial
    file under the final name."""
    max_bytes = MEDIA_MAX_BYTES if max_bytes is None else max_bytes
    hosts = MEDIA_HOSTS if hosts is None else hosts
    if not media_url_allowed(url, hosts):
        host = urllib.parse.urlsplit(url).hostname if url else None
        raise ValueError(f"media host not allowed: {host!r}")
    opener = opener or urllib.request.build_opener(_CheckedRedirect(hosts))
    os.makedirs(os.path.dirname(dest_path), exist_ok=True)
    tmp = dest_path + ".part"
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    try:
        with opener.open(req, timeout=timeout) as resp, \
                open(tmp, "wb") as f:
            declared = resp.headers.get("Content-Length") if \
                getattr(resp, "headers", None) is not None else None
            if declared and declared.isdigit() and int(declared) > max_bytes:
                raise RuntimeError(f"attachment exceeds {max_bytes} bytes")
            total = 0
            while True:
                chunk = resp.read(65536)
                if not chunk:
                    break
                total += len(chunk)
                if total > max_bytes:
                    raise RuntimeError(f"attachment exceeds {max_bytes} bytes")
                f.write(chunk)
        os.replace(tmp, dest_path)
    finally:
        if os.path.exists(tmp):
            os.remove(tmp)
    return dest_path


def parse_message_event(event_type, d, fetch_media=None, media_dir=None):
    """Normalize a GROUP_AT/C2C dispatch payload into a burst, or
    return None for events we do not queue.

    Attachments (images, files, voice, video) become extra message
    entries. With fetch_media (callable(url, dest_path) -> path) they
    are downloaded into media_dir under a name derived from the msg id
    (a redelivery overwrites the same file instead of piling up
    copies); a failed download keeps the entry with media_error + url
    so the worker still sees that something arrived."""
    if event_type not in ("GROUP_AT_MESSAGE_CREATE", "C2C_MESSAGE_CREATE"):
        return None
    msg_id = d.get("id")
    if not msg_id:
        return None
    author = d.get("author") or {}
    if event_type == "GROUP_AT_MESSAGE_CREATE":
        openid = author.get("member_openid") or author.get("id")
        reply = {"target": "group", "group_openid": d.get("group_openid"),
                 "msg_id": msg_id}
        api_path = f"/v2/groups/{d.get('group_openid')}/messages"
    else:
        openid = author.get("user_openid") or author.get("id")
        reply = {"target": "user", "user_openid": openid, "msg_id": msg_id}
        api_path = f"/v2/users/{openid}/messages"
    reply["api_path"] = api_path
    text = (d.get("content") or "").strip()
    entries = []
    if text:
        entries.append({"message_id": msg_id, "kind": "text", "text": text,
                        "timestamp": d.get("timestamp")})
    stem = hashlib.sha1(str(msg_id).encode()).hexdigest()[:16]
    for i, att in enumerate(d.get("attachments") or []):
        if not isinstance(att, dict):
            continue
        url = _attachment_url(att.get("url"))
        fname = att.get("filename") or ""
        kind = _attachment_kind(att.get("content_type"), fname)
        entry = {"message_id": msg_id, "kind": kind, "file_name": fname,
                 "media_url": url, "timestamp": d.get("timestamp")}
        ext_override = None
        if kind == "voice":
            # Voice: the platform's own transcript goes into the text
            # stream so Muse can answer without decoding SILK; the WAV
            # rendition (when offered) is downloaded instead of SILK.
            asr = (att.get("asr_refer_text") or "").strip()
            if asr:
                entry["asr_refer_text"] = asr
                entry["text"] = f"[语音转写] {asr}"
            wav = _attachment_url(att.get("voice_wav_url"))
            if wav:
                url = wav
                entry["media_url"] = wav
                ext_override = "wav"
        if not url:
            entry["media_error"] = "attachment has no url"
        elif fetch_media is not None and media_dir:
            ext = ext_override or (
                fname.rsplit(".", 1)[-1][:8] if "." in fname else
                {"image": "jpg", "video": "mp4", "voice": "silk"}.get(
                    kind, "bin"))
            ext = rc.sanitize_key(ext) or "bin"
            dest = os.path.join(media_dir, f"{stem}-{i}.{ext}")
            try:
                entry["media_path"] = fetch_media(url, dest)
            except Exception as e:
                entry["media_error"] = f"download failed: {str(e)[:120]}"
        entries.append(entry)
    if not entries:
        # Nothing parseable (e.g. empty content, no attachments): still
        # surface the turn instead of dropping it silently.
        entries.append({"message_id": msg_id, "kind": "text", "text": "",
                        "timestamp": d.get("timestamp")})
    return rc.make_burst(
        channel="qq",
        idempotency_key=str(msg_id),
        sender={"id": openid, "scope": reply["target"]},
        reply=reply,
        messages=entries,
        first_ts=d.get("timestamp") or rc.now_iso(),
        last_ts=d.get("timestamp") or rc.now_iso(),
    )


class QQFrontCore:
    """One gateway session: identify/resume, heartbeat, dispatch ->
    enqueue. run_session() returns when the socket dies; run()
    reconnects with backoff and resumes when possible."""

    def __init__(self, http, ws_factory, token_mgr, enqueue,
                 clock=time.time, sleep=time.sleep, log=log,
                 fetch_media=None, media_dir=None, allowed_openids=None,
                 liveness=None):
        self.http = http
        self.liveness = liveness
        self.ws_factory = ws_factory
        self.tokens = token_mgr
        self.enqueue = enqueue  # callable(burst) -> path
        self.clock = clock
        self.sleep = sleep
        self.log = log
        self.fetch_media = fetch_media
        self.media_dir = media_dir
        self.allowed_openids = frozenset(allowed_openids or ())
        self.session_id = None
        self.seq = None
        self.heartbeat_interval = 45.0
        self._last_heartbeat = 0.0
        self._heartbeat_acked = True
        self.identified = False  # READY/RESUMED seen in this session
        self.dropped_senders = 0

    def _beat(self):
        if self.liveness is not None:
            self.liveness.beat("gateway")

    # -- frame handling -------------------------------------------------

    def handle_frame(self, frame):
        """Process one decoded gateway frame. Returns an action:
        'hello' | 'identified' | 'dispatch' | 'heartbeat_ack' |
        'reconnect' | 'invalid_session' | 'ignored'.

        The dispatch seq is recorded only AFTER the frame was handled:
        if enqueue raises, the session drops with the previous seq and
        the Resume replays this event instead of skipping it."""
        op = frame.get("op")
        if op == 10:  # Hello
            self.heartbeat_interval = (
                (frame.get("d") or {}).get("heartbeat_interval", 45000)
                / 1000.0)
            return "hello"
        if op == 11:
            self._heartbeat_acked = True
            return "heartbeat_ack"
        if op == 7:
            return "reconnect"
        if op == 9:
            return "invalid_session"
        if op == 0:  # Dispatch
            t = frame.get("t")
            d = frame.get("d") or {}
            if t == "READY":
                self.session_id = d.get("session_id")
                self.identified = True
                result = "identified"
            elif t == "RESUMED":
                self.identified = True
                result = "identified"
            else:
                result = self._dispatch_message(t, d)
            if frame.get("s") is not None:
                self.seq = frame["s"]
            return result
        return "ignored"

    def _dispatch_message(self, t, d):
        if t not in ("GROUP_AT_MESSAGE_CREATE", "C2C_MESSAGE_CREATE"):
            return "ignored"
        if self.allowed_openids:
            author = d.get("author") or {}
            sender = (author.get("member_openid") or author.get("user_openid")
                      or author.get("id"))
            if sender not in self.allowed_openids:
                self.dropped_senders += 1
                self.log("QQ_FRONT: dropped a message from a sender not in "
                         f"QQ_ALLOWED_OPENIDS (total {self.dropped_senders})")
                return "ignored"
        burst = parse_message_event(t, d, fetch_media=self.fetch_media,
                                    media_dir=self.media_dir)
        if burst is None:
            return "ignored"
        self.enqueue(burst)  # raises -> seq not advanced -> replay
        return "dispatch"

    def identify_payload(self, token, resume=False):
        if resume and self.session_id:
            return {"op": 6, "d": {"token": f"QQBot {token}",
                                    "session_id": self.session_id,
                                    "seq": self.seq}}
        return {"op": 2, "d": {"token": f"QQBot {token}",
                               "intents": INTENTS_GROUP_C2C,
                               "shard": [0, 1],
                               "properties": {"$os": "linux",
                                              "$browser": "muse-front",
                                              "$device": "muse-front"}}}

    def maybe_heartbeat(self, ws, now=None):
        """Send op1 if due. Raises ConnectionError when the previous
        heartbeat was never ACKed (zombie connection -> reconnect)."""
        now = self.clock() if now is None else now
        if now - self._last_heartbeat >= self.heartbeat_interval:
            if not self._heartbeat_acked:
                raise ConnectionError(
                    "gateway: previous heartbeat not acknowledged")
            ws.send_text(json.dumps({"op": 1, "d": self.seq}))
            self._last_heartbeat = now
            self._heartbeat_acked = False
            return True
        return False

    # -- session loop ---------------------------------------------------

    def run_session(self):
        self.identified = False
        token = self.tokens.get()
        gw = self.http.get_json(f"{API_BASE}/gateway", token=token)
        url = gw.get("url")
        if not url:
            raise RuntimeError("gateway endpoint returned no url")
        ws = self.ws_factory(url)
        try:
            hello = json.loads(ws.recv_text())
            if self.handle_frame(hello) != "hello":
                raise RuntimeError("gateway: expected Hello frame")
            resuming = bool(self.session_id)
            ws.send_text(json.dumps(
                self.identify_payload(token, resume=resuming)))
            self._last_heartbeat = self.clock()
            self._heartbeat_acked = True
            while True:
                self._beat()
                self.maybe_heartbeat(ws)
                # Wake up no later than the next heartbeat is due: the
                # old loop blocked in recv past the socket timeout on an
                # idle connection, so no heartbeat was ever sent and
                # every session died after ~40 s.
                wait = (self._last_heartbeat + self.heartbeat_interval
                        - self.clock())
                raw = ws.recv_text(timeout=max(wait, 0.05))
                if raw is None:
                    continue
                was_identified = self.identified
                action = self.handle_frame(json.loads(raw))
                if action == "identified" and not was_identified:
                    self.log("QQ_FRONT: gateway session "
                             f"{'resumed' if resuming else 'ready'}")
                if action == "reconnect":
                    return "resume"
                if action == "invalid_session":
                    # d=True means resumable per platform docs; treat
                    # any op9 as drop-session (conservative, VERIFY).
                    self.session_id = None
                    self.seq = None
                    return "identify"
        finally:
            ws.close()

    def run(self, max_sessions=None):
        backoff = 1
        sessions = 0
        while max_sessions is None or sessions < max_sessions:
            sessions += 1
            self._beat()
            try:
                mode = self.run_session()
                backoff = 1
                self.log(f"QQ_FRONT: gateway asked to reconnect ({mode})")
                if mode == "identify":
                    self.sleep(1)
            except Exception as e:
                if self.identified:
                    # The session was healthy until now: a fresh drop,
                    # not a persistent failure — reconnect quickly.
                    backoff = 1
                self.log(f"QQ_FRONT: session dropped ({type(e).__name__}: "
                         f"{str(e)[:160]}); reconnecting in {backoff}s")
                if not isinstance(e, (OSError, HttpError)):
                    traceback.print_exc()
                self._beat()  # a backoff sleep is progress, not a hang
                self.sleep(backoff)
                backoff = min(backoff * 2, 60)


# --------------------------------------------------------------------------
# Outbox side: passive replies via the OpenAPI
# --------------------------------------------------------------------------


class SeqLedger:
    """Persistent passive-reply bookkeeping per msg_id: the next
    msg_seq and how many replies were already attempted.

    The platform dedupes on (msg_id, msg_seq), so a seq must never be
    reused for a DIFFERENT message — the old in-memory counter
    restarted at 1 after every front restart. A seq is reserved (and
    written to disk) BEFORE the send; a failed send keeps it consumed
    (no reuse, no guessing whether it was delivered). path=None keeps
    the ledger in memory (tests)."""

    def __init__(self, path=None, clock=time.time, keep_secs=3 * 3600):
        self.path = path
        self.clock = clock
        self.keep_secs = keep_secs
        self._lock = threading.Lock()
        self._msgs = self._load() if path else {}

    def _load(self):
        try:
            data = rc.load_json(self.path)
        except FileNotFoundError:
            return {}
        except Exception as e:
            # Worst case of starting empty: a reused seq is REJECTED by
            # the platform (duplicate msg_seq) — never a double message.
            log(f"QQ_FRONT: seq ledger unreadable ({type(e).__name__}); "
                "starting empty")
            return {}
        msgs = data.get("msgs") if isinstance(data, dict) else None
        return msgs if isinstance(msgs, dict) else {}

    def used(self, msg_id):
        with self._lock:
            return int((self._msgs.get(str(msg_id)) or {}).get("used", 0))

    def reserve(self, msg_id):
        """Return the msg_seq to use for one more reply to msg_id."""
        with self._lock:
            now = self.clock()
            key = str(msg_id)
            ent = self._msgs.get(key) or {}
            seq = int(ent.get("next", 1))
            self._msgs[key] = {"next": seq + 1,
                               "used": int(ent.get("used", 0)) + 1,
                               "ts": now}
            cutoff = now - self.keep_secs
            for k in [k for k, v in self._msgs.items()
                      if float((v or {}).get("ts", 0)) < cutoff]:
                del self._msgs[k]
            if self.path:
                rc.atomic_write_json(self.path,
                                     {"version": 1, "msgs": self._msgs})
            return seq


class PartialSendError(RuntimeError):
    """A send failed after `sent` messages of the reply went out."""

    def __init__(self, msg, sent, total):
        super().__init__(msg)
        self.sent = sent
        self.total = total


def split_text(text, limit):
    """Split text into chunks of at most `limit` chars, preferring
    paragraph, then line, then sentence boundaries."""
    text = (text or "").strip()
    out = []
    while len(text) > limit:
        half = limit // 2
        cut = text.rfind("\n\n", 0, limit + 1)
        if cut < half:
            cut = text.rfind("\n", 0, limit + 1)
        if cut < half:
            cut = max(text.rfind(p, 0, limit) for p in "。！？；.!?;")
            cut = cut + 1 if cut >= half else -1
        if cut < half:
            cut = limit
        head = text[:cut].rstrip()
        if head:
            out.append(head)
        text = text[cut:].lstrip()
    if text:
        out.append(text)
    return out


def plan_messages(bubbles, chunk_chars=TEXT_CHUNK_CHARS):
    """Turn outbox bubbles into the list of platform messages to send.
    Each op: {"kind": "text"|"markdown", "text"} or
    {"kind": "media", "media_type", "path"}."""
    ops = []
    for b in bubbles:
        t = b.get("type")
        if t in ("text", "markdown"):
            for part in split_text(b.get("text"), chunk_chars):
                ops.append({"kind": t, "text": part})
        elif t in MEDIA_FILE_TYPES:
            ops.append({"kind": "media", "media_type": t,
                        "path": b.get("path")})
        else:
            raise ValueError(f"unsupported bubble type for QQ: {t!r}")
    return ops


def merge_text_ops(ops, chunk_chars=TEXT_CHUNK_CHARS):
    """Merge adjacent same-kind text ops while they fit one message —
    used only when a reply would exceed the per-msg_id reply budget."""
    out = []
    for op in ops:
        prev = out[-1] if out else None
        if prev and op["kind"] in ("text", "markdown") and \
                prev["kind"] == op["kind"] and \
                len(prev["text"]) + 2 + len(op["text"]) <= chunk_chars:
            out[-1] = {"kind": op["kind"],
                       "text": prev["text"] + "\n\n" + op["text"]}
        else:
            out.append(dict(op))
    return out


def resolve_upload_path(path, roots=None, max_bytes=None):
    """Validate an outbound media path: a regular file under one of the
    allowed roots (symlinks resolved first), non-empty, size-capped.
    Returns the real path; raises ValueError otherwise."""
    roots = UPLOAD_ROOTS if roots is None else roots
    max_bytes = UPLOAD_MAX_BYTES if max_bytes is None else max_bytes
    if not path:
        raise ValueError("media bubble has no path")
    real = os.path.realpath(path)
    if not any(real.startswith(os.path.realpath(r) + os.sep) for r in roots):
        raise ValueError(
            f"media path {path!r} is outside the allowed upload dirs "
            "(push it with send_reply.py, which stores it in outbox-media/)")
    try:
        st = os.stat(real)
    except FileNotFoundError:
        raise ValueError(f"media file not found on the front server: {path!r}")
    if not stat.S_ISREG(st.st_mode):
        raise ValueError(f"media path is not a regular file: {path!r}")
    if st.st_size == 0:
        raise ValueError(f"media file is empty: {path!r}")
    if st.st_size > max_bytes:
        raise ValueError(f"media file is {st.st_size} bytes, over the "
                         f"{max_bytes}-byte upload limit")
    return real


def _sniff_image(data):
    if data[:8] == b"\x89PNG\r\n\x1a\n":
        return "png"
    if data[:3] == b"\xff\xd8\xff":
        return "jpg"
    if data[:6] in (b"GIF87a", b"GIF89a"):
        return "gif"
    if data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return "webp"
    return None


class QQSender:
    """Sends one outbox reply as passive replies (msg_id + msg_seq).

    Rules (unchanged in spirit since the skeleton):
      - nothing is retried except one token refresh on HTTP 401;
      - an expired passive window is a terminal failure, never
        upgraded to a proactive message;
      - NEW: per-scene windows (C2C 60 min / group 5 min), a per-msg_id
        reply budget checked BEFORE anything is sent, persistent
        msg_seq (SeqLedger), long-text splitting, media upload
        (/files + msg_type 7) with every upload done before the first
        message, optional native markdown (msg_type 2)."""

    def __init__(self, http, token_mgr, clock=time.time,
                 reply_window_secs=None, ledger=None,
                 c2c_window_secs=REPLY_WINDOW_C2C_SECS,
                 group_window_secs=REPLY_WINDOW_GROUP_SECS,
                 max_replies=MAX_REPLIES_PER_MSG,
                 chunk_chars=TEXT_CHUNK_CHARS,
                 markdown=MARKDOWN_ENABLED, upload_roots=None,
                 log=log):
        self.http = http
        self.tokens = token_mgr
        self.clock = clock
        if reply_window_secs is None and _LEGACY_WINDOW:
            reply_window_secs = float(_LEGACY_WINDOW)
        self.reply_window_secs = reply_window_secs
        self.c2c_window_secs = c2c_window_secs
        self.group_window_secs = group_window_secs
        self.ledger = ledger or SeqLedger(clock=clock)
        self.max_replies = max_replies
        self.chunk_chars = chunk_chars
        self.markdown = markdown
        self.upload_roots = upload_roots
        self.log = log

    # -- helpers ---------------------------------------------------------

    def window_for(self, reply_block):
        if self.reply_window_secs is not None:
            return self.reply_window_secs
        if reply_block.get("target") == "user":
            return self.c2c_window_secs
        return self.group_window_secs

    def check_window(self, reply_block, enqueued_at_ts):
        if enqueued_at_ts is None:
            return
        window = self.window_for(reply_block)
        age = self.clock() - enqueued_at_ts
        if age > window - REPLY_WINDOW_MARGIN_SECS:
            raise RuntimeError(
                f"passive-reply window expired for this msg_id ({age:.0f}s "
                f"old, window {window:.0f}s); not sending (and NOT "
                "upgrading to a proactive message)")

    def _post(self, path, body):
        token = self.tokens.get()
        try:
            return self.http.post_json(API_BASE + path, body, token=token)
        except HttpError as e:
            # Only a 401 is retried: the platform rejected the request
            # before acting on it, so one token refresh + one resend of
            # the SAME body is an auth recovery, not a blind retry.
            # Anything else (5xx, timeout, network) may have been
            # delivered — it fails terminally into outbox/failed/.
            if e.status != 401:
                raise
            self.tokens.invalidate()
            token = self.tokens.get()
            return self.http.post_json(API_BASE + path, body, token=token)

    def _upload(self, reply_block, op):
        real = resolve_upload_path(op["path"], self.upload_roots)
        with open(real, "rb") as f:
            data = f.read()
        if op["media_type"] == "image":
            fmt = _sniff_image(data)
            if fmt == "webp":
                raise ValueError("QQ does not accept webp images; convert "
                                 "to png/jpg first")
            if fmt is None:
                raise ValueError(f"{op['path']!r} is not a png/jpg/gif image")
        files_path = reply_block["api_path"].rsplit("/", 1)[0] + "/files"
        body = {"file_type": MEDIA_FILE_TYPES[op["media_type"]],
                "file_data": base64.b64encode(data).decode("ascii"),
                "srv_send_msg": False}
        resp = self._post(files_path, body) or {}
        file_info = resp.get("file_info")
        if not file_info:
            raise RuntimeError(
                f"media upload returned no file_info: {str(resp)[:200]}")
        return file_info

    def _send_op(self, reply_block, op):
        msg_id = reply_block["msg_id"]
        api_path = reply_block["api_path"]

        def text_body(text, seq):
            return {"content": text, "msg_type": 0,
                    "msg_id": msg_id, "msg_seq": seq}

        seq = self.ledger.reserve(msg_id)
        if op["kind"] == "media":
            # msg_type 7: content must be at least one space (documented
            # platform quirk).
            return self._post(api_path, {
                "msg_type": 7, "content": " ",
                "media": {"file_info": op["file_info"]},
                "msg_id": msg_id, "msg_seq": seq})
        if op["kind"] == "markdown" and self.markdown:
            try:
                return self._post(api_path, {
                    "msg_type": 2, "markdown": {"content": op["text"]},
                    "msg_id": msg_id, "msg_seq": seq})
            except HttpError as e:
                # A 4xx is a definite rejection (nothing was delivered),
                # typically "markdown not permitted": resend once as
                # plain text, if the reply budget still allows it.
                if e.status is None or e.status >= 500 or \
                        self.ledger.used(msg_id) >= self.max_replies:
                    raise
                self.log(f"QQ_FRONT: markdown rejected (HTTP {e.status}); "
                         "sending as plain text")
                seq = self.ledger.reserve(msg_id)
        return self._post(api_path, text_body(op["text"], seq))

    # -- public API ------------------------------------------------------

    def send_reply(self, reply):
        """Send one validated outbox reply. Returns {"messages_sent": n,
        "uploads": m}. Raises before sending anything when the window,
        budget, or any media upload fails; raises PartialSendError when
        a send fails after some messages already went out."""
        rb = reply["reply"]
        msg_id = rb["msg_id"]
        self.check_window(rb, reply.get("in_reply_to_enqueued_ts"))
        ops = plan_messages(reply["bubbles"], self.chunk_chars)
        room = self.max_replies - self.ledger.used(msg_id)
        if len(ops) > room:
            ops = merge_text_ops(ops, self.chunk_chars)
        if len(ops) > room:
            raise RuntimeError(
                f"reply needs {len(ops)} messages but only {max(room, 0)} "
                f"passive replies are left for this msg_id (limit "
                f"{self.max_replies}); nothing sent — shorten the reply or "
                "use fewer media bubbles")
        uploads = 0
        for op in ops:  # every upload first: a bad file sends nothing
            if op["kind"] == "media":
                op["file_info"] = self._upload(rb, op)
                uploads += 1
        sent = 0
        for op in ops:
            try:
                self._send_op(rb, op)
            except Exception as e:
                if sent == 0:
                    raise
                raise PartialSendError(
                    f"failed after {sent}/{len(ops)} messages were sent: "
                    f"{type(e).__name__}: {e}", sent, len(ops))
            sent += 1
        return {"messages_sent": sent, "uploads": uploads}

    def send_bubble(self, reply_block, bubble, key, enqueued_at_ts=None):
        """Single-bubble convenience wrapper around send_reply."""
        return self.send_reply({"reply": reply_block, "bubbles": [bubble],
                                "idempotency_key": key,
                                "in_reply_to_enqueued_ts": enqueued_at_ts})


def _iso_to_ts(raw):
    try:
        from datetime import datetime
        return datetime.fromisoformat(raw).timestamp()
    except (TypeError, ValueError):
        return None


def process_outbox_once(outbox_dir, sender, clock=time.time, log=log):
    """Claim/settle discipline: claim by
    rename, send in order, sent/ on success, failed/ on any failure,
    never auto-retry. The result sidecar carries timing for latency
    analysis (tools/qq_latency_report.py)."""
    outcomes = []
    for path in rc.scan_json_dir(outbox_dir):
        try:
            peek = rc.load_json(path)
        except Exception:
            peek = None
        if isinstance(peek, dict) and peek.get("channel") not in (
                None, "qq"):
            # Shared outbox: another front owns this file. Do not
            # claim it and do not settle it as this front's failure.
            continue
        claimed = rc.claim_file(path)
        if claimed is None:
            continue
        name = os.path.basename(path)
        claimed_at = clock()
        try:
            arrived_at = os.path.getmtime(claimed)  # mv keeps write mtime
        except OSError:
            arrived_at = None
        timing = {"arrived_at": arrived_at, "claimed_at": claimed_at}
        enq_ts = created_ts = None
        try:
            reply = rc.validate_outbox(
                peek if peek is not None else rc.load_json(claimed))
            if reply["channel"] != "qq":
                raise ValueError(
                    f"reply channel is {reply['channel']!r}, not 'qq'")
            enq_ts = reply.get("in_reply_to_enqueued_ts")
            created_ts = _iso_to_ts(reply.get("created_at"))
            summary = sender.send_reply(reply) or {}
            done = clock()
            timing.update(_timing_fields(enq_ts, created_ts, arrived_at,
                                         claimed_at, done))
            rc.finish_claim(claimed, os.path.join(outbox_dir, "sent"),
                            {"ok": True, "sent_at": rc.now_iso(done),
                             "messages_sent": summary.get("messages_sent"),
                             "uploads": summary.get("uploads"),
                             "timing": timing})
            log(f"QQ_FRONT: sent {name} ({summary.get('messages_sent')} msg)"
                + _timing_log(timing))
            outcomes.append((name, True))
        except Exception as e:
            done = clock()
            timing.update(_timing_fields(enq_ts, created_ts, arrived_at,
                                         claimed_at, done))
            result = {"ok": False, "failed_at": rc.now_iso(done),
                      "error": str(e)[:300], "timing": timing}
            if isinstance(e, PartialSendError):
                result["messages_sent_before_failure"] = e.sent
                result["messages_total"] = e.total
            rc.finish_claim(claimed, os.path.join(outbox_dir, "failed"),
                            result)
            log(f"QQ_FRONT: send FAILED {name}: {str(e)[:200]}")
            outcomes.append((name, False))
    return outcomes


def _timing_fields(enq_ts, created_ts, arrived_at, claimed_at, done):
    def d(a, b):
        return round(b - a, 3) if a is not None and b is not None else None
    return {"done_at": done,
            "enqueue_to_reply_created_s": d(enq_ts, created_ts),
            "reply_created_to_arrived_s": d(created_ts, arrived_at),
            "arrived_to_claimed_s": d(arrived_at, claimed_at),
            "send_s": d(claimed_at, done),
            "enqueue_to_sent_s": d(enq_ts, done)}


def _timing_log(t):
    total = t.get("enqueue_to_sent_s")
    if total is None:
        return ""
    parts = [f"enqueue→sent {total:.1f}s"]
    for k, label in (("enqueue_to_reply_created_s", "muse"),
                     ("reply_created_to_arrived_s", "push"),
                     ("arrived_to_claimed_s", "outbox"),
                     ("send_s", "api")):
        if t.get(k) is not None:
            parts.append(f"{label} {t[k]:.1f}s")
    return " [" + ", ".join(parts) + "]"


def prune_old_files(directory, max_age_secs, now=None):
    """Delete regular files older than max_age_secs in one directory
    (non-recursive). Returns the number removed."""
    now = time.time() if now is None else now
    removed = 0
    try:
        names = os.listdir(directory)
    except OSError:
        return 0
    for n in names:
        p = os.path.join(directory, n)
        try:
            st = os.lstat(p)
            if stat.S_ISREG(st.st_mode) and now - st.st_mtime > max_age_secs:
                os.remove(p)
                removed += 1
        except OSError:
            continue
    return removed


def outbox_watcher(outbox_dir, sender, stop_event, poll_secs=None,
                   liveness=None):
    # 0.5 s by default (was 2 s): the outbox holds a handful of files at
    # most, so a scan is ~free and replies leave up to 1.5 s sooner.
    if poll_secs is None:
        poll_secs = float(os.environ.get("QQ_OUTBOX_POLL_SECS", "0.5"))
    if liveness is not None:
        liveness.beat("outbox")
    # Only this channel's stranded claims: the outbox is shared, and a
    # QQ restart must never settle another front's in-flight send.
    rc.recover_stranded_sending(outbox_dir, channel="qq")
    while not stop_event.is_set():
        if liveness is not None:
            liveness.beat("outbox")
        try:
            process_outbox_once(outbox_dir, sender)
        except Exception:
            traceback.print_exc()
        stop_event.wait(poll_secs)


# --------------------------------------------------------------------------
# Process liveness (systemd watchdog + self-exit on a stalled worker)
# --------------------------------------------------------------------------

class Liveness:
    """Last-progress timestamps of the worker threads."""

    def __init__(self, clock=time.monotonic):
        self.clock = clock
        self._beats = {}
        self._lock = threading.Lock()

    def beat(self, name):
        with self._lock:
            self._beats[name] = self.clock()

    def ages(self):
        now = self.clock()
        with self._lock:
            return {k: now - v for k, v in self._beats.items()}


def health_problems(threads, ages, limits):
    """List of human-readable problems ([] = healthy)."""
    problems = []
    for name, t in threads.items():
        if not t.is_alive():
            problems.append(f"{name} thread died")
    for name, limit in limits.items():
        age = ages.get(name)
        if age is None:
            problems.append(f"{name} never reported progress")
        elif age > limit:
            problems.append(f"{name} stalled for {age:.0f}s (limit {limit:.0f}s)")
    return problems


def sd_notify(msg, env=None):
    """Send one sd_notify datagram; False when not under systemd."""
    addr = (env if env is not None else os.environ).get("NOTIFY_SOCKET")
    if not addr:
        return False
    if addr.startswith("@"):
        addr = "\0" + addr[1:]
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as s:
            s.connect(addr)
            s.sendall(msg.encode())
        return True
    except OSError:
        return False


def main():
    app_id, secret = load_credentials()
    http = HttpTransport()
    tokens = TokenManager(http, app_id, secret)
    os.makedirs(INBOX_DIR, exist_ok=True)
    os.makedirs(OUTBOX_DIR, exist_ok=True)
    os.makedirs(STATE_DIR, exist_ok=True)
    os.makedirs(OUTBOX_MEDIA_DIR, exist_ok=True)

    def enqueue(burst):
        path, _created = rc.enqueue_burst(INBOX_DIR, burst)
        return path

    live = Liveness()
    live.beat("gateway")
    live.beat("outbox")
    sender = QQSender(http, tokens, ledger=SeqLedger(SEQ_LEDGER_PATH))
    stop = threading.Event()
    t_out = threading.Thread(target=outbox_watcher, name="outbox",
                             args=(OUTBOX_DIR, sender, stop),
                             kwargs={"liveness": live}, daemon=True)
    core = QQFrontCore(http, ws_connect, tokens, enqueue,
                       fetch_media=download_attachment, media_dir=MEDIA_DIR,
                       allowed_openids=ALLOWED_OPENIDS, liveness=live)
    t_gw = threading.Thread(target=core.run, name="gateway", daemon=True)
    t_out.start()
    t_gw.start()
    log("QQ_FRONT: started (enqueue-only; sender allowlist "
        f"{'ON, %d id(s)' % len(ALLOWED_OPENIDS) if ALLOWED_OPENIDS else 'off'}"
        f"; markdown {'on' if MARKDOWN_ENABLED else 'off'}"
        f"; watchdog {'systemd' if os.environ.get('NOTIFY_SOCKET') else 'self'})")
    sd_notify("READY=1")
    started = time.time()
    last_prune = 0.0
    threads = {"gateway": t_gw, "outbox": t_out}
    limits = {"gateway": GATEWAY_STALL_SECS, "outbox": OUTBOX_STALL_SECS}
    while True:
        time.sleep(HEALTH_INTERVAL_SECS)
        ages = live.ages()
        problems = health_problems(threads, ages, limits)
        try:
            rc.atomic_write_json(HEALTH_PATH, {
                "pid": os.getpid(), "updated_at": rc.now_iso(),
                "started_at": rc.now_iso(started),
                "healthy": not problems, "problems": problems,
                "progress_age_s": {k: round(v, 1) for k, v in ages.items()},
                "gateway_identified": core.identified})
        except OSError:
            pass
        if problems:
            log("QQ_FRONT: UNHEALTHY (" + "; ".join(problems) +
                ") — exiting so systemd restarts the front")
            stop.set()
            os._exit(3)
        sd_notify("WATCHDOG=1")
        if time.time() - last_prune > 3600:
            last_prune = time.time()
            n = prune_old_files(OUTBOX_MEDIA_DIR,
                                OUTBOX_MEDIA_KEEP_DAYS * 86400)
            if n:
                log(f"QQ_FRONT: pruned {n} old file(s) from outbox-media/")


if __name__ == "__main__":
    main()
