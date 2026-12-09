#!/usr/bin/env python3
"""Hermes: a burst during the route chat's turn is one turn after it.

    python3 tests/test_hermes_batching.py      (the suite runs it in .venv)

A messaging gateway admits each injected message as its own FIFO turn
(Hermes gateway/run_plugin_injection.py: one claimed admission per message),
so a burst that arrived while the route's chat was working was a turn per
message afterwards. The plugin now holds what arrives between that chat's
pre_llm_call (a turn starts) and its on_session_end (every run ends, completed
or interrupted), and hands it over as ONE text at the stream's next line —
a keepalive at most STREAM_KEEPALIVE away.

Held messages are unacked: a refusal or a quit leaves them on the broker,
which offers them again. The ack lifecycle is unchanged: the turn that
carries the batch is seen, and every id in it is acked.

The REAL plugin in the stubbed Hermes of test_hermes_client.py, against the
FakeBroker that replays what is unacked on every connection.
"""
import sys
import time
from pathlib import Path

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import test_hermes_client as th  # noqa: E402

fails: list[str] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    print(f"{'ok  ' if ok else 'FAIL'} {name}")
    if not ok:
        fails.append(f"{name}: {detail}")


def texts(ctx):
    return [c for c, _ in ctx.injected if "<channel" in c]


def main() -> int:
    # --- a burst during the route's turn -------------------------------------
    fb = th.FakeBroker()
    mod = th.load(fb.url)
    ctx = th.Ctx("bot", config=th.ON)
    th.start(mod, ctx)
    inst = th.ctx_inst(ctx)
    th.until(lambda: inst.state["connected"], 3)
    ctx.turn(th.GROUP, "s1", "the human's question", end=False)
    for i in ("m1", "m2", "m3"):
        fb.live.put(th.msg(i, f"msg-{i}"))
    time.sleep(1.0)
    check("while the route's chat runs a turn, nothing is injected",
          texts(ctx) == [], str(ctx.injected)[:300])
    check("and the three are held, unacked",
          all(inst.deliveries.get(i, {}).get("state") == "held"
              for i in ("m1", "m2", "m3")) and not fb.acked,
          str(inst.deliveries))
    st = ctx.call("a2a_channel_status", th.ALICE)
    check("the doctor shows them held", st["push"].get("held") == 3,
          str(st["push"])[:300])
    ctx.end_turn(th.GROUP, "s1")
    check("when the turn ends, they go over as ONE injection",
          th.until(lambda: len(texts(ctx)) == 1, 3), str(ctx.injected)[:400])
    t = texts(ctx)[0] if texts(ctx) else ""
    check("under one header, in arrival order, each in its envelope",
          t.startswith("[a2a] 3 messages arrived while you were working:")
          and t.find("msg-m1") < t.find("msg-m2") < t.find("msg-m3")
          and t.count('<channel source="a2a"') == 3, t[:300])
    check("into the route chat",
          ctx.injected[-1][1].get("chat_id") == "-100", str(ctx.injected[-1:]))
    ctx.turn(th.GROUP, "s2", t)
    check("the turn that carries the batch is seen, and every id acked",
          th.until(lambda: {"m1", "m2", "m3"} <= set(fb.acked), 3),
          str(fb.acked))

    # --- idle: straight in -------------------------------------------------
    n = len(texts(ctx))
    fb.live.put(th.msg("m4", "msg-m4"))
    check("a message to an idle route chat goes in at once, plain",
          th.until(lambda: len(texts(ctx)) == n + 1, 3)
          and texts(ctx)[-1].startswith('<channel source="a2a"'),
          str(texts(ctx)[-1:])[:300])

    # --- an interrupted run ends the hold too --------------------------------
    ctx.turn(th.GROUP, "s3", "another question", end=False)
    fb.live.put(th.msg("m5", "msg-m5"))
    time.sleep(0.6)
    held = inst.deliveries.get("m5", {}).get("state")
    ctx.end_turn(th.GROUP, "s3", interrupted=True)
    check("a run that ends interrupted releases what was held",
          held == "held"
          and th.until(lambda: any("msg-m5" in x for x in texts(ctx)), 3),
          f"{held} {texts(ctx)[-1:]}")

    # --- a turn in another chat does not hold the route ----------------------
    n = len(texts(ctx))
    ctx.turn(th.ELSEWHERE, "s-other", "unrelated", end=False)
    fb.live.put(th.msg("m6", "msg-m6"))
    check("a turn in ANOTHER chat does not hold the route's mail",
          th.until(lambda: len(texts(ctx)) == n + 1, 3),
          str(inst.deliveries.get("m6")))
    th.stop(ctx)
    fb.close()

    # --- a refused batch is offered again ------------------------------------
    fb = th.FakeBroker()
    mod = th.load(fb.url)
    ctx = th.Ctx("bot", config=th.ON)
    th.start(mod, ctx)
    inst = th.ctx_inst(ctx)
    th.until(lambda: inst.state["connected"], 3)
    ctx.turn(th.GROUP, "s1", "q", end=False)
    fb.live.put(th.msg("r1", "msg-r1"))
    fb.live.put(th.msg("r2", "msg-r2"))
    time.sleep(0.6)
    ctx.inject_result = False
    streams = fb.streams
    ctx.end_turn(th.GROUP, "s1")
    check("a refused batch acks nothing, and the stream is reopened",
          th.until(lambda: fb.streams > streams, 5)
          and not {"r1", "r2"} & set(fb.acked), f"{fb.streams} {fb.acked}")
    ctx.inject_result = True
    # Everything injected after the refused attempt (texts(ctx)[0]).
    later = lambda: " ".join(texts(ctx)[1:])  # noqa: E731
    check("so the broker offers both again, and they go in",
          th.until(lambda: "msg-r1" in later() and "msg-r2" in later(), 6),
          str(texts(ctx))[:400])
    th.stop(ctx)
    fb.close()

    # --- stale: expired while held, and an old batch says how old ----------
    # The broker never hands over an expired message, but one can expire
    # while held here; shown late it reads as current.
    fb = th.FakeBroker()
    mod = th.load(fb.url)
    ctx = th.Ctx("bot", config=th.ON)
    th.start(mod, ctx)
    inst = th.ctx_inst(ctx)
    th.until(lambda: inst.state["connected"], 3)
    ctx.turn(th.GROUP, "s1", "q", end=False)
    now = time.time()
    old = now - 6300                       # 1h45m ago
    fb.live.put(dict(th.msg("x1", "msg-x1"), ts=now, expires_at=now + 1.0))
    fb.live.put(dict(th.msg("x2", "msg-x2"), ts=old))
    fb.live.put(dict(th.msg("x3", "msg-x3"), ts=now))
    time.sleep(1.6)
    ctx.end_turn(th.GROUP, "s1")
    check("the held batch goes over when the turn ends",
          th.until(lambda: len(texts(ctx)) == 1, 3), str(ctx.injected)[:300])
    t = texts(ctx)[0] if texts(ctx) else ""
    hhmm = mod.iso_utc(old)[11:16]
    check("the one that expired while held is not in it",
          "msg-x1" not in t and "msg-x2" in t and "msg-x3" in t, t[:400])
    check("its header says how old the oldest is and that one expired",
          t.startswith(f"[a2a] 2 messages arrived while you were working "
                       f"(oldest sent {hhmm} UTC, 1h45m ago; 1 expired "
                       f"message dropped unread):"), t[:200])
    check("every envelope says when it was sent",
          f'sent="{mod.iso_utc(old)}"' in t and t.count(' sent="') == 2,
          t[:400])
    check("the expired one is acked unread, so the broker retires it",
          th.until(lambda: "x1" in fb.acked, 3), str(fb.acked))
    st = ctx.call("a2a_channel_status", th.ALICE)
    check("and the doctor counts it",
          st["push"].get("expired_dropped") == 1, str(st["push"])[:300])
    th.stop(ctx)
    fb.close()

    # --- a quit while holding ------------------------------------------------
    fb = th.FakeBroker()
    mod = th.load(fb.url)
    ctx = th.Ctx("bot", config=th.ON)
    th.start(mod, ctx)
    inst = th.ctx_inst(ctx)
    th.until(lambda: inst.state["connected"], 3)
    ctx.turn(th.GROUP, "s1", "q", end=False)
    fb.live.put(th.msg("q1", "msg-q1"))
    time.sleep(0.6)
    th.stop(ctx)
    check("held at unload: never injected, never acked — the broker keeps it",
          texts(ctx) == [] and "q1" not in fb.acked
          and any(m["id"] == "q1" for m in fb.unacked), str(fb.unacked)[:200])
    fb.close()

    print()
    for f in fails:
        print("FAIL", f)
    print("FAILED" if fails else
          "PASS — a burst during the route's turn is one Hermes turn after it")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
