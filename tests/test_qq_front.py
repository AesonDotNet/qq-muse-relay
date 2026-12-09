import json
import os
import socket
import sys
import tempfile
import threading
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import relay_common as rc
from front import qq_front as qf


class FakeHttp:
    def __init__(self):
        self.posts = []
        self.token_calls = 0

    def post_json(self, url, body, token=None):
        self.posts.append((url, body, token))
        if url == qf.TOKEN_URL:
            self.token_calls += 1
            return {"access_token": f"tok{self.token_calls}",
                    "expires_in": 7200}
        return {"id": "sent1"}

    def get_json(self, url, token=None):
        assert url.endswith("/gateway")
        return {"url": "wss://gateway.example/ws"}


class FakeWs:
    def __init__(self, frames):
        self.frames = list(frames)
        self.sent = []
        self.closed = False

    def send_text(self, text):
        self.sent.append(json.loads(text))

    def recv_text(self, timeout=None):
        # timeout: the session loop passes the time left until the next
        # heartbeat (2026-12-04 heartbeat fix); a scripted fake never
        # idles, so it is accepted and ignored.
        if not self.frames:
            raise ConnectionError("script exhausted")
        return json.dumps(self.frames.pop(0))

    def close(self):
        self.closed = True


def make_core(http=None, frames=None, enqueued=None):
    http = http or FakeHttp()
    tokens = qf.TokenManager(http, "appid", "secret-value")
    enqueued = enqueued if enqueued is not None else []
    core = qf.QQFrontCore(http, lambda url: FakeWs(frames or []),
                          tokens, enqueued.append,
                          clock=lambda: 1000.0, sleep=lambda s: None,
                          log=lambda *a: None)
    return core, http, enqueued


GROUP_EVENT = {"op": 0, "s": 7, "t": "GROUP_AT_MESSAGE_CREATE",
               "d": {"id": "gmsg1", "group_openid": "G1",
                     "author": {"member_openid": "M1"},
                     "content": "@bot hello", "timestamp": "2026-12-04T14:00:00+08:00"}}
C2C_EVENT = {"op": 0, "s": 8, "t": "C2C_MESSAGE_CREATE",
             "d": {"id": "cmsg1", "author": {"user_openid": "U1"},
                   "content": "hi there", "timestamp": "2026-12-04T14:01:00+08:00"}}


class CredentialTests(unittest.TestCase):
    def write_env(self, d, body, mode=0o600):
        p = os.path.join(d, "qq-bot.env")
        with open(p, "w") as f:
            f.write(body)
        os.chmod(p, mode)
        return p

    def test_loads_0600(self):
        with tempfile.TemporaryDirectory() as d:
            p = self.write_env(d, "QQ_APP_ID=123\nQQ_APP_SECRET=s3cr3t\n")
            self.assertEqual(qf.load_credentials(p), ("123", "s3cr3t"))

    def test_refuses_world_readable(self):
        with tempfile.TemporaryDirectory() as d:
            p = self.write_env(d, "QQ_APP_ID=1\nQQ_APP_SECRET=x\n",
                               mode=0o644)
            with self.assertRaises(qf.CredentialError):
                qf.load_credentials(p)

    def test_missing_key_error_names_key_not_value(self):
        with tempfile.TemporaryDirectory() as d:
            p = self.write_env(d, "QQ_APP_ID=onlyid\n")
            with self.assertRaises(qf.CredentialError) as cm:
                qf.load_credentials(p)
            self.assertIn("QQ_APP_SECRET", str(cm.exception))
            self.assertNotIn("onlyid", str(cm.exception))


class TokenTests(unittest.TestCase):
    def test_token_cached_until_near_expiry(self):
        http = FakeHttp()
        tm = qf.TokenManager(http, "appid", "secret", clock=lambda: 0.0)
        self.assertEqual(tm.get(), "tok1")
        self.assertEqual(tm.get(), "tok1")
        self.assertEqual(http.token_calls, 1)
        tm.invalidate()
        self.assertEqual(tm.get(), "tok2")


class EventParseTests(unittest.TestCase):
    def test_group_event(self):
        b = qf.parse_message_event(GROUP_EVENT["t"], GROUP_EVENT["d"])
        self.assertEqual(b["channel"], "qq")
        self.assertEqual(b["idempotency_key"], "gmsg1")
        self.assertEqual(b["reply"]["target"], "group")
        self.assertEqual(b["reply"]["api_path"],
                         "/v2/groups/G1/messages")
        self.assertEqual(b["sender"]["id"], "M1")
        self.assertEqual(b["texts"], ["@bot hello"])
        # No credential-shaped material in the burst.
        self.assertNotIn("secret", json.dumps(b).lower())

    def test_c2c_event(self):
        b = qf.parse_message_event(C2C_EVENT["t"], C2C_EVENT["d"])
        self.assertEqual(b["reply"]["api_path"], "/v2/users/U1/messages")
        self.assertEqual(b["reply"]["msg_id"], "cmsg1")

    def test_other_events_ignored(self):
        self.assertIsNone(qf.parse_message_event("GROUP_MESSAGE_CREATE",
                                                 {"id": "x"}))
        self.assertIsNone(qf.parse_message_event(
            "GROUP_AT_MESSAGE_CREATE", {"content": "no id"}))


class CoreFrameTests(unittest.TestCase):
    def test_hello_sets_heartbeat_interval(self):
        core, _h, _e = make_core()
        action = core.handle_frame({"op": 10,
                                    "d": {"heartbeat_interval": 30000}})
        self.assertEqual(action, "hello")
        self.assertEqual(core.heartbeat_interval, 30.0)

    def test_ready_stores_session(self):
        core, _h, _e = make_core()
        core.handle_frame({"op": 0, "t": "READY", "s": 1,
                           "d": {"session_id": "sess1"}})
        self.assertEqual(core.session_id, "sess1")
        self.assertEqual(core.seq, 1)

    def test_dispatch_enqueues_and_tracks_seq(self):
        core, _h, enq = make_core()
        action = core.handle_frame(GROUP_EVENT)
        self.assertEqual(action, "dispatch")
        self.assertEqual(len(enq), 1)
        self.assertEqual(core.seq, 7)

    def test_identify_payload_intents(self):
        core, _h, _e = make_core()
        p = core.identify_payload("tok")
        self.assertEqual(p["op"], 2)
        self.assertEqual(p["d"]["intents"], 1 << 25)
        self.assertEqual(p["d"]["token"], "QQBot tok")

    def test_resume_payload_after_ready(self):
        core, _h, _e = make_core()
        core.handle_frame({"op": 0, "t": "READY", "s": 3,
                           "d": {"session_id": "sess9"}})
        p = core.identify_payload("tok", resume=True)
        self.assertEqual(p["op"], 6)
        self.assertEqual(p["d"]["session_id"], "sess9")
        self.assertEqual(p["d"]["seq"], 3)

    def test_heartbeat_due(self):
        core, _h, _e = make_core()
        core.heartbeat_interval = 10
        ws = FakeWs([])
        self.assertTrue(core.maybe_heartbeat(ws, now=100.0))
        self.assertEqual(ws.sent[0]["op"], 1)
        self.assertFalse(core.maybe_heartbeat(ws, now=101.0))

    def test_full_session_flow(self):
        frames = [{"op": 10, "d": {"heartbeat_interval": 45000}},
                  {"op": 0, "t": "READY", "s": 1,
                   "d": {"session_id": "s1"}},
                  GROUP_EVENT]
        core, http, enq = make_core(frames=frames)
        held = {}

        orig_factory = core.ws_factory
        def factory(url):
            ws = orig_factory(url)
            held["ws"] = ws
            return ws
        core.ws_factory = factory
        with self.assertRaises(ConnectionError):
            core.run_session()  # script exhausts after the dispatch
        ws = held["ws"]
        self.assertEqual(ws.sent[0]["op"], 2)  # Identify was sent
        self.assertEqual(len(enq), 1)
        self.assertTrue(ws.closed)


class SenderTests(unittest.TestCase):
    def make_sender(self, now=1000.0):
        http = FakeHttp()
        tm = qf.TokenManager(http, "appid", "secret", clock=lambda: now)
        return qf.QQSender(http, tm, clock=lambda: now), http

    def test_passive_reply_body(self):
        sender, http = self.make_sender()
        burst = qf.parse_message_event(GROUP_EVENT["t"], GROUP_EVENT["d"])
        sender.send_bubble(burst["reply"],
                           {"type": "text", "text": "answer"}, "gmsg1")
        url, body, token = http.posts[-1]
        self.assertTrue(url.endswith("/v2/groups/G1/messages"))
        self.assertEqual(body["msg_id"], "gmsg1")
        self.assertEqual(body["msg_type"], 0)
        self.assertEqual(body["content"], "answer")
        self.assertEqual(token, "tok1")

    def test_msg_seq_increments_per_message(self):
        sender, http = self.make_sender()
        burst = qf.parse_message_event(GROUP_EVENT["t"], GROUP_EVENT["d"])
        for _ in range(2):
            sender.send_bubble(burst["reply"],
                               {"type": "text", "text": "x"}, "gmsg1")
        seqs = [b["msg_seq"] for _u, b, _t in http.posts
                if b.get("msg_id")]
        self.assertEqual(seqs, [1, 2])

    def test_expired_window_refused(self):
        sender, _h = self.make_sender(now=10000.0)
        burst = qf.parse_message_event(GROUP_EVENT["t"], GROUP_EVENT["d"])
        with self.assertRaises(RuntimeError):
            sender.send_bubble(burst["reply"],
                               {"type": "text", "text": "late"}, "gmsg1",
                               enqueued_at_ts=1000.0)

    def test_media_bubble_outside_upload_dirs_rejected(self):
        # Since 2026-12-09 media IS sent, but only from outbox-media/ or
        # media/qq/ on the front server — an arbitrary path is refused.
        sender, _h = self.make_sender()
        burst = qf.parse_message_event(GROUP_EVENT["t"], GROUP_EVENT["d"])
        with self.assertRaises(ValueError):
            sender.send_bubble(burst["reply"],
                               {"type": "image", "path": "/x.png"}, "gmsg1")


class OutboxTests(unittest.TestCase):
    def test_outbox_round_trip_and_failure(self):
        with tempfile.TemporaryDirectory() as d:
            outbox = os.path.join(d, "outbox")
            os.makedirs(outbox)
            burst = qf.parse_message_event(GROUP_EVENT["t"],
                                           GROUP_EVENT["d"])
            reply = {"version": 1, "channel": "qq",
                     "idempotency_key": "gmsg1", "reply": burst["reply"],
                     "bubbles": [{"type": "text", "text": "ok"}]}
            with open(os.path.join(outbox, "r.json"), "w") as f:
                json.dump(reply, f)
            sender, _h = self.make_sender_ok()
            outcomes = qf.process_outbox_once(outbox, sender)
            self.assertEqual(outcomes, [("r.json", True)])
            self.assertTrue(rc.scan_json_dir(
                os.path.join(outbox, "sent")))

    def make_sender_ok(self):
        http = FakeHttp()
        tm = qf.TokenManager(http, "appid", "secret", clock=lambda: 0.0)
        return qf.QQSender(http, tm, clock=lambda: 0.0), http

    def test_wrong_channel_is_skipped_untouched(self):
        with tempfile.TemporaryDirectory() as d:
            outbox = os.path.join(d, "outbox")
            os.makedirs(outbox)
            reply = {"version": 1, "channel": "wechat",
                     "idempotency_key": "m1",
                     "reply": {"to": "u1", "context_token": "ctx"},
                     "bubbles": [{"type": "text", "text": "ok"}]}
            path = os.path.join(outbox, "r.json")
            with open(path, "w") as f:
                json.dump(reply, f)
            sender, http = self.make_sender_ok()
            outcomes = qf.process_outbox_once(outbox, sender)
            self.assertEqual(outcomes, [])
            self.assertTrue(os.path.exists(path))
            self.assertEqual(rc.scan_json_dir(
                os.path.join(outbox, "failed")), [])
            self.assertEqual(
                [p for p in http.posts if p[1].get("msg_id")], [])

    def test_watcher_start_recovers_stranded_claim(self):
        # Recovery is channel-scoped since 2026-12-04: the outbox is
        # shared, so the QQ watcher settles only 'qq-*' claims and must
        # leave another channel's in-flight claim alone.
        with tempfile.TemporaryDirectory() as d:
            outbox = os.path.join(d, "outbox")
            os.makedirs(outbox)
            stranded = os.path.join(outbox, "qq-stuck-1.json.sending")
            other = os.path.join(outbox, "wechat-stuck-2.json.sending")
            old = time.time() - 301
            for p in (stranded, other):
                with open(p, "w") as f:
                    json.dump({"x": 1}, f)
                os.utime(p, (old, old))
            sender, _h = self.make_sender_ok()
            stop = threading.Event()
            stop.set()
            qf.outbox_watcher(outbox, sender, stop)
            self.assertFalse(os.path.exists(stranded))
            failed = rc.scan_json_dir(os.path.join(outbox, "failed"))
            self.assertTrue(any(p.endswith("qq-stuck-1.json")
                                for p in failed))
            self.assertTrue(os.path.exists(other))  # not this front's claim
            self.assertFalse(any("wechat-stuck-2" in p for p in failed))


class StdlibWsFrameTests(unittest.TestCase):
    """Frame codec exercised over a local socketpair (no network)."""

    def test_recv_unmasked_text_frame_and_send_masked(self):
        a, b = socket.socketpair()
        try:
            ws = qf.StdlibWebSocket.__new__(qf.StdlibWebSocket)
            ws._sock = a
            ws._buf = b""
            # Fields __init__ sets since the 2026-12-04 fix: the full
            # socket timeout, and the fragment buffer of a message
            # still being received.
            ws._timeout = 5
            ws._frag = []
            payload = b"hello qq"
            b.sendall(bytes([0x81, len(payload)]) + payload)
            self.assertEqual(ws.recv_text(), "hello qq")
            ws.send_text("pong-text")
            head = b.recv(2)
            self.assertEqual(head[0], 0x81)
            self.assertTrue(head[1] & 0x80)  # client frames are masked
            ln = head[1] & 0x7F
            mask = b.recv(4)
            raw = b.recv(ln)
            plain = bytes(x ^ mask[i % 4] for i, x in enumerate(raw))
            self.assertEqual(plain, b"pong-text")
        finally:
            a.close()
            b.close()


if __name__ == "__main__":
    unittest.main()
