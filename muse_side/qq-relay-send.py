#!/usr/bin/env python3
"""One-call QQ reply for the Muse worker: newer-message check +
send_reply.py + delivery check.

Usage:
  qq-relay-send.py BURST.json "reply text" [--markdown]
                   [--image LOCAL] [--video LOCAL] [--consume OTHER_BURST]...

Before sending, scans the local relay inbox for a newer burst from the
same sender. If one exists, prints `NEWER <path>` and exits 3 without
sending, so the worker can merge and call again. Otherwise runs
muse_client/send_reply.py --qq, waits (one SSH call) for the front
server to settle the reply into outbox/sent or outbox/failed, records
timing lines, deletes the consumed burst file(s) after a successful
push, and touches the warm marker. A failed send is reported, never
retried.

Prints `RESULT sent|failed|unverified key=...`; exit 0 = sent,
4 = failed, 5 = unverified, 3 = NEWER, other = push failed.
Uses the same RELAY_* environment as muse_client/relay.py.
"""
import argparse
import glob
import json
import os
import shutil
import subprocess
import sys
import time

HOME = os.path.expanduser("~")
REPO = os.environ.get(
    "QQ_MUSE_RELAY_DIR",
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, REPO)
from muse_client.relay import (  # noqa: E402
    DEFAULT_REMOTE_DIR, SshRunner, safe_name)

RELAY_DIR = os.environ.get("RELAY_DIR", os.path.join(HOME, "messaging-relay"))
INBOX_DIR = os.environ.get("RELAY_INBOX_DIR", os.path.join(RELAY_DIR, "inbox"))
PROC_DIR = os.environ.get("RELAY_PROC_DIR",
                          os.path.join(RELAY_DIR, "processing"))
TIMING_LOG = os.environ.get("RELAY_TIMING_LOG",
                            os.path.join(RELAY_DIR, "timing.log"))
WARM_MARKER = os.environ.get(
    "RELAY_WARM_MARKER", os.path.join(HOME, "hooks/state/qq-relay-warm"))
SEND_REPLY = os.path.join(REPO, "muse_client", "send_reply.py")
REMOTE_OUTBOX = DEFAULT_REMOTE_DIR.rstrip("/") + "/outbox"


def timing(label, detail=""):
    try:
        os.makedirs(os.path.dirname(TIMING_LOG), exist_ok=True)
        with open(TIMING_LOG, "a", encoding="utf-8") as f:
            f.write(f"{time.time():.9f} {label}"
                    + (f" {detail}" if detail else "") + "\n")
    except OSError:
        pass


def load_burst(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def sender_id(burst):
    sender = burst.get("sender") or {}
    return sender.get("id") if isinstance(sender, dict) else None


def claim(path):
    """Move an inbox burst into processing/; return its current path."""
    path = os.path.abspath(path)
    os.makedirs(PROC_DIR, exist_ok=True)
    if os.path.dirname(path) == os.path.abspath(INBOX_DIR):
        dest = os.path.join(PROC_DIR, os.path.basename(path))
        if os.path.abspath(dest) != path:
            shutil.move(path, dest)
            path = dest
    try:
        os.utime(path, None)
    except OSError:
        pass
    return path


def find_newer(sender, exclude_paths, inbox_dir=None):
    excluded = {os.path.abspath(p) for p in exclude_paths}
    for path in sorted(glob.glob(os.path.join(inbox_dir or INBOX_DIR,
                                              "*.json"))):
        if os.path.abspath(path) in excluded:
            continue
        try:
            burst = load_burst(path)
        except Exception:
            continue
        if sender is not None and sender_id(burst) == sender:
            return path
    return None


def verify_settled(reply_name, timeout_secs=30, runner=None):
    """Ask the front server (one SSH call) to wait for sent/failed."""
    if os.environ.get("RELAY_NO_VERIFY") == "1":
        return "unverified"
    reply_name = safe_name(reply_name)  # never interpolate an unsafe name
    remote = (
        f"for i in $(seq 1 {int(timeout_secs)}); do "
        f"if [ -e '{REMOTE_OUTBOX}/sent/{reply_name}' ]; then echo sent; exit 0; fi; "
        f"if [ -e '{REMOTE_OUTBOX}/failed/{reply_name}' ]; then echo failed; exit 0; fi; "
        "sleep 1; done; echo unverified")
    try:
        rc, out, _err = (runner or SshRunner()).ssh(
            remote, timeout=timeout_secs + 20)
        lines = out.decode("utf-8", "replace").strip().splitlines()
        if rc == 0 and lines and lines[-1] in ("sent", "failed",
                                               "unverified"):
            return lines[-1]
    except Exception:
        pass
    return "unverified"


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("burst")
    ap.add_argument("text")
    ap.add_argument("--consume", action="append", default=[],
                    help="extra merged burst file to delete after push")
    ap.add_argument("--verify-timeout", type=int, default=30)
    args, passthrough = ap.parse_known_args(argv)

    burst_path = claim(args.burst)
    consume_paths = [claim(p) for p in args.consume]
    burst = load_burst(burst_path)
    sender = sender_id(burst)
    key = burst.get("idempotency_key", "")

    newer = find_newer(sender, [burst_path] + consume_paths)
    if newer:
        timing("newer", f"key={key} newer={os.path.basename(newer)}")
        print(f"NEWER {newer}")
        return 3

    timing("send_call", f"key={key}")
    cmd = [sys.executable, SEND_REPLY, "--qq", burst_path, args.text,
           *passthrough]
    proc = subprocess.run(cmd, capture_output=True, text=True)
    if proc.stdout:
        sys.stdout.write(proc.stdout)
    if proc.stderr:
        sys.stderr.write(proc.stderr)
    if proc.returncode != 0:
        timing("push_failed", f"key={key} rc={proc.returncode}")
        print(f"PUSH_FAILED rc={proc.returncode}")
        return proc.returncode or 1

    timing("pushed", f"key={key}")
    result = verify_settled(os.path.basename(burst_path),
                            timeout_secs=args.verify_timeout)
    timing(result, f"key={key}")

    for path in [burst_path] + consume_paths:
        try:
            os.unlink(path)
        except OSError:
            pass
    try:
        os.makedirs(os.path.dirname(WARM_MARKER), exist_ok=True)
        with open(WARM_MARKER, "a", encoding="utf-8"):
            pass
        os.utime(WARM_MARKER, None)
    except OSError:
        pass
    print(f"RESULT {result} key={key}")
    return 0 if result == "sent" else (4 if result == "failed" else 5)


if __name__ == "__main__":
    sys.exit(main())
