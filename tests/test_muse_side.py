"""Offline tests for the muse_side templates (no Muse runtime, no ssh)."""
import importlib.util
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stdout

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import relay_common as rc  # noqa: E402


def load(name):
    path = os.path.join(ROOT, "muse_side", name)
    spec = importlib.util.spec_from_file_location(
        name.replace("-", "_").replace(".py", ""), path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


summary = load("qq-relay-burst-summary.py")
send = load("qq-relay-send.py")


def write_burst(d, key, sender="U1", texts=("hi",)):
    burst = rc.make_burst(
        channel="qq", idempotency_key=key, sender={"id": sender,
                                                   "scope": "user"},
        reply={"target": "user", "user_openid": sender, "msg_id": key,
               "api_path": f"/v2/users/{sender}/messages"},
        messages=[{"message_id": key, "kind": "text", "text": t}
                  for t in texts])
    path = os.path.join(d, rc.burst_filename("qq", key))
    rc.atomic_write_json(path, burst)
    return path


class SummaryTests(unittest.TestCase):
    def test_payload_carries_texts_sender_and_path(self):
        with tempfile.TemporaryDirectory() as d:
            p = write_burst(d, "m1", texts=("你好", "在吗"))
            out = io.StringIO()
            with redirect_stdout(out):
                summary.main(["--pending", "1", p])
            doc = json.loads(out.getvalue())
            b = doc["bursts"][0]
            self.assertEqual(b["texts"], ["你好", "在吗"])
            self.assertEqual(b["sender_id"], "U1")
            self.assertEqual(b["path"], os.path.abspath(p))
            self.assertFalse(b["texts_truncated"])
            self.assertNotIn("image_test_pending", doc)

    def test_truncation_and_bad_file(self):
        texts, cut = summary.truncate_texts(["a" * 1500, "b" * 1500], 2000)
        self.assertTrue(cut)
        self.assertEqual(sum(len(t) for t in texts), 2000)
        with tempfile.TemporaryDirectory() as d:
            bad = os.path.join(d, "bad.json")
            with open(bad, "w") as f:
                f.write("{")
            out = io.StringIO()
            with redirect_stdout(out):
                summary.main([bad])
            self.assertIn("summary_errors", json.loads(out.getvalue()))


class SendWrapperTests(unittest.TestCase):
    def test_find_newer_same_sender_only(self):
        with tempfile.TemporaryDirectory() as d:
            cur = write_burst(d, "m1", sender="U1")
            write_burst(d, "m2", sender="OTHER")
            self.assertIsNone(send.find_newer("U1", [cur], inbox_dir=d))
            newer = write_burst(d, "m3", sender="U1")
            self.assertEqual(send.find_newer("U1", [cur], inbox_dir=d),
                             newer)

    def test_verify_settled_parses_runner_output(self):
        class Runner:
            def __init__(self, out, rc_=0):
                self.out, self.rc, self.cmds = out, rc_, []

            def ssh(self, cmd, timeout=None):
                self.cmds.append(cmd)
                return self.rc, self.out, ""
        r = Runner(b"sent\n")
        self.assertEqual(send.verify_settled("qq-m1-abc.json", 5, runner=r),
                         "sent")
        self.assertIn("/outbox/sent/qq-m1-abc.json", r.cmds[0])
        self.assertEqual(send.verify_settled(
            "qq-m1-abc.json", 5, runner=Runner(b"failed\n")), "failed")
        self.assertEqual(send.verify_settled(
            "qq-m1-abc.json", 5, runner=Runner(b"", 255)), "unverified")
        with self.assertRaises(ValueError):
            send.verify_settled("x'; rm -rf ~; '.json", 5, runner=r)


class ShellTemplateTests(unittest.TestCase):
    def test_shell_syntax(self):
        for name in ("qq-relay-watch.sh", "qq-relay-warm-wait.sh"):
            subprocess.run(["bash", "-n", os.path.join(ROOT, "muse_side",
                                                       name)], check=True)

    def test_hook_json_matches_prompt(self):
        with open(os.path.join(ROOT, "muse_side", "qq-relay-hook.json"),
                  encoding="utf-8") as f:
            hook = json.load(f)
        with open(os.path.join(ROOT, "muse_side", "qq-relay-prompt.txt"),
                  encoding="utf-8") as f:
            prompt = f.read().strip()
        self.assertEqual(hook["prompt"], prompt)
        self.assertTrue(hook["script_path"].endswith("qq-relay-watch.sh"))


if __name__ == "__main__":
    unittest.main()
