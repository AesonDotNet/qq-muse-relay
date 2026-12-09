#!/usr/bin/env python3
"""Push one composed reply from the Muse VM into the front server's outbox.

Usage:
  python3 send_reply.py REPLY.json [--remote-dir ...] [ssh opts...]
  python3 send_reply.py --wechat INBOX_BURST.json "reply text"
                        [--image PATH] [--file PATH]   # build + push
  python3 send_reply.py --qq INBOX_BURST.json "reply text"
                        [--markdown] [--image P] [--video P] [--file P]

QQ media (2026-12-09): --image/--video/--file take a LOCAL path on
the Muse VM. The bytes are pushed to the front server outbox-media/ first and the
bubble carries the the front server path — the front only uploads files from
there. Images must be png/jpg/gif (no webp); --file is accepted by
the front but the platform currently refuses file_type 4. Every
media upload happens before the first message is sent, so a bad file
fails the whole reply instead of sending half of it. A reply may use
at most 4 messages per QQ msg_id (long text is split ~1800 chars per
message and counts too). --markdown sends TEXT as a markdown bubble
(plain text unless the front has QQ_MARKDOWN=1).

The reply file (see README "Outbox format") is validated locally,
then uploaded to the front server outbox/ via a tmp file + atomic mv; the
front's watcher claims it from there. The remote file name is
derived from (channel, idempotency_key) exactly like inbox names,
so re-pushing the same reply targets the same name and the front's
send ledger / msg_seq bookkeeping dedupes downstream.

For QQ, the burst's enqueue timestamp is carried as
in_reply_to_enqueued_ts so the front can refuse a passive reply
whose platform window has already expired instead of sending blind.

This script never sends anything itself — it only queues a file on
the front server. Delivery happens in the front, under its no-retry rules.
"""
import argparse
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import relay_common as rc  # noqa: E402
from muse_client.relay import RemoteFront, SshRunner  # noqa: E402


def build_reply(burst, bubbles):
    """Build an outbox reply dict answering one inbox burst."""
    reply = {
        "version": rc.FORMAT_VERSION,
        "channel": burst["channel"],
        "idempotency_key": burst["idempotency_key"],
        "reply": burst["reply"],
        "bubbles": bubbles,
        "created_at": rc.now_iso(),
    }
    if burst["channel"] == "qq":
        # Epoch seconds of the original enqueue, for the front's
        # passive-reply window check. Parsed from the burst's
        # enqueued_at; omitted (window check skipped) if unparseable.
        raw = burst.get("enqueued_at")
        if raw:
            try:
                from datetime import datetime
                reply["in_reply_to_enqueued_ts"] = \
                    datetime.fromisoformat(raw).timestamp()
            except ValueError:
                pass
    return rc.validate_outbox(reply)


def build_bubbles(remote, text, markdown=False, images=(), videos=(),
                  files=()):
    """Text bubble first, then media bubbles. With a remote (QQ), local
    media files are pushed to the front server outbox-media/ and the bubble gets
    the front-server path; without one, paths pass through unchanged."""
    bubbles = []
    if text:
        bubbles.append({"type": "markdown" if markdown else "text",
                        "text": text})
    for kind, paths in (("image", images), ("video", videos),
                        ("file", files)):
        for p in paths or ():
            path = remote.push_media(p) if remote is not None else p
            bubbles.append({"type": kind, "path": path})
    return bubbles


def reply_filename(reply):
    return rc.burst_filename(reply["channel"], reply["idempotency_key"])


def push(remote, reply):
    rc.validate_outbox(reply)
    name = reply_filename(reply)
    data = (json.dumps(reply, ensure_ascii=False, indent=1) + "\n").encode()
    remote.push_outbox(name, data)
    print(f"PUSHED {reply['channel']} key={reply['idempotency_key']} "
          f"-> outbox/{name}")
    return name


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("source", help="reply JSON, or inbox burst JSON "
                                   "with --wechat/--qq and TEXT")
    ap.add_argument("text", nargs="?")
    ap.add_argument("--wechat", action="store_true")
    ap.add_argument("--qq", action="store_true")
    ap.add_argument("--image", action="append", default=[])
    ap.add_argument("--video", action="append", default=[])
    ap.add_argument("--file", action="append", default=[])
    ap.add_argument("--markdown", action="store_true",
                    help="QQ: send TEXT as a markdown bubble")
    ap.add_argument("--remote-dir")
    ap.add_argument("--host")
    ap.add_argument("--user")
    ap.add_argument("--port", type=int)
    ap.add_argument("--key")
    a = ap.parse_args(argv)
    with open(a.source, encoding="utf-8") as f:
        doc = json.load(f)
    kw = {k: v for k, v in (("host", a.host), ("user", a.user),
                            ("port", a.port), ("key", a.key)) if v}
    remote = RemoteFront(SshRunner(**kw),
                         **({"remote_dir": a.remote_dir}
                            if a.remote_dir else {}))
    if a.wechat or a.qq:
        if not a.text and not (a.image or a.video or a.file):
            ap.error("TEXT (or at least one media file) is required "
                     "with --wechat/--qq")
        bubbles = build_bubbles(remote if a.qq else None, a.text,
                                markdown=a.markdown and a.qq,
                                images=a.image, videos=a.video,
                                files=a.file)
        reply = build_reply(doc, bubbles)
    else:
        reply = rc.validate_outbox(doc)
    push(remote, reply)
    return 0


if __name__ == "__main__":
    sys.exit(main())
