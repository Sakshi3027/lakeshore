"""Chaos: the whole pipeline under traffic, with a seeded random schedule of faults.

Every process runs under a small supervisor that restarts it when it dies, the way a
process manager or Kubernetes would: the load generator, capture, the lake writer and
the mirrors. While traffic with schema changes flows, the harness breaks things:

    kill-capture / kill-writer / kill-mirror / kill-load   SIGKILL, no warning
    writer-dies-before-commit   next writer start dies with its files written, not committed
    restart-kafka               the broker goes away and comes back
    restart-source              Postgres itself restarts; capture reconnects to its slot
    restart-catalog             the Iceberg catalog database restarts mid-commit
    pause-storage               S3 storage freezes for a few seconds

Lake maintenance (compaction, snapshot expiry, orphan file deletion) runs throughout.

When traffic ends everything drains, and `lakeshore verify` checks every promise.
The same seed gives the same schedule, so a failure can be replayed.
"""

from __future__ import annotations

import datetime as dt
import json
import random
import signal
import subprocess
import sys
import threading
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path

from . import checks, lab
from .config import Lab

ROOT = Path(__file__).resolve().parent.parent
FAULTS = ["kill-capture", "kill-writer", "kill-mirror", "kill-load", "writer-dies-before-commit",
          "restart-kafka", "restart-source", "restart-catalog", "pause-storage"]


class Supervised:
    """Runs a command again whenever it exits, until stopped."""

    def __init__(self, name: str, argv, log: Path, until: float | None = None) -> None:
        self.name, self.argv, self.log, self.until = name, argv, log, until
        self.proc: subprocess.Popen | None = None
        self.starts = 0
        self.stopping = False
        self.thread = threading.Thread(target=self._loop, daemon=True)

    def start(self) -> Supervised:
        self.thread.start()
        return self

    def _loop(self) -> None:
        with self.log.open("a") as out:
            while not self.stopping:
                if self.until is not None and time.monotonic() >= self.until:
                    return
                argv = self.argv() if callable(self.argv) else self.argv
                self.starts += 1
                self.proc = subprocess.Popen(argv, stdout=out, stderr=subprocess.STDOUT, cwd=ROOT)
                self.proc.wait()
                if not self.stopping:
                    time.sleep(1)

    def kill(self) -> None:
        if self.proc and self.proc.poll() is None:
            self.proc.send_signal(signal.SIGKILL)

    def stop(self, sig=signal.SIGTERM, timeout: float = 30) -> None:
        self.stopping = True
        if self.proc and self.proc.poll() is None:
            self.proc.send_signal(sig)
            try:
                self.proc.wait(timeout)
            except subprocess.TimeoutExpired:
                self.proc.kill()
        self.thread.join(timeout)

    def done(self) -> bool:
        return not self.thread.is_alive()


@dataclass
class Fault:
    at: float
    kind: str


@dataclass
class RunResult:
    seed: int
    started: str
    traffic_seconds: float
    faults: list[dict]
    starts: dict[str, int]
    catch_up_seconds: float
    ok: bool
    promises: list[dict] = field(default_factory=list)
    traffic_end: float = 0
    samples: list[dict] = field(default_factory=list)


def schedule(seed: int, seconds: float, count: int) -> list[Fault]:
    """Faults at random moments, spaced out, every kind at least once when count allows."""
    rng = random.Random(seed)
    kinds = FAULTS[:] if count >= len(FAULTS) else rng.sample(FAULTS, count)
    kinds += [rng.choice(FAULTS) for _ in range(count - len(kinds))]
    rng.shuffle(kinds)
    gap = (seconds - 8) / count
    return [Fault(round(4 + i * gap + rng.uniform(0, gap * 0.6), 1), k) for i, k in enumerate(kinds)]


def compose(*args: str) -> None:
    subprocess.run(["docker", "compose", "-f", str(lab.COMPOSE), *args], check=True,
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def run(seed: int, *, seconds: float = 60, faults: int = 9, rate: float = 80, out: Path | None = None,
        fresh: bool = True, log=print) -> RunResult:
    out = out or ROOT / "runs" / "chaos"
    work = out / f"seed-{seed}"
    if work.exists():
        for f in work.iterdir():
            f.unlink()
    work.mkdir(parents=True, exist_ok=True)
    py = [sys.executable, "-m", "lakeshore.cli"]
    if fresh:
        log("fresh lab")
        compose("down", "-v")
        compose("up", "-d", "--wait")
        bad = [c for c in lab.wait(180) if not c.ok]
        if bad:
            raise RuntimeError(f"lab not ready: {bad}")
    truth_path = str(work / "truth.jsonl")
    plan = schedule(seed, seconds, faults)
    crash_next = {"n": 0}

    def writer_argv():
        n, crash_next["n"] = crash_next["n"], 0
        return py + ["write", "--batch", "40", "--every", "0.5", "--quiet", "--crash-before-commit", str(n)]

    started = time.monotonic()
    deadline = started + seconds
    procs = {
        "capture": Supervised("capture", [str(ROOT / "bin" / "capture"), "-sink", "kafka", "-slot", "chaos",
                                          "-batch", "200", "-metrics", ":9201"], work / "capture.log").start(),
        "writer": Supervised("writer", writer_argv, work / "writer.log").start(),
        "mirror": Supervised("mirror", py + ["mirror", "--follow", "1"], work / "mirror.log").start(),
        # Maintenance runs the whole time, aggressively: compacting under the writer and the
        # mirrors, expiring snapshots, deleting files nothing points to.
        "maintain": Supervised("maintain", py + ["maintain", "--every", "4", "--min-files", "4", "--keep-minutes",
                                                 "0.5", "--keep-last", "8", "--min-age", "20"],
                               work / "maintain.log").start(),
    }
    samples: list[dict] = []
    sampling = threading.Event()
    sampler = threading.Thread(target=_sample_loop, args=(samples, started, sampling), daemon=True)
    sampler.start()
    time.sleep(3)
    procs["load"] = Supervised(
        "load", lambda: py + ["load", "--seconds", f"{max(0.5, deadline - time.monotonic()):.1f}",
                              "--rate", str(rate), "--ddl-every", str(int(rate * seconds / 6)),
                              "--seed", str(seed), "--truth", truth_path, "--quiet"],
        work / "load.log", until=deadline).start()

    done: list[dict] = []
    for fault in plan:
        wait = started + 3 + fault.at - time.monotonic()
        if wait > 0:
            time.sleep(wait)
        log(f"  {fault.at:5.1f}s  {fault.kind}")
        hit = round(time.monotonic() - started, 1)
        inject(fault.kind, procs, crash_next, seed)
        done.append(asdict(fault) | {"t": hit})

    while not procs["load"].done():
        time.sleep(0.5)
    traffic_end = time.monotonic()
    log("traffic done, draining")
    _wait_for_capture(Lab(), slot="chaos")
    # Caught up means every part of the lake shows the newest source commit.
    settle = time.monotonic() + 60
    while time.monotonic() < settle:
        last = samples[-1]["fresh"] if samples else {}
        if len(last) >= 4 and all(v == 0 for v in last.values()):
            break
        time.sleep(0.5)
    caught_up = time.monotonic() - traffic_end
    time.sleep(2)
    sampling.set()
    sampler.join(10)
    for name in ("capture", "writer", "mirror", "maintain"):
        procs[name].stop()
    subprocess.run(py + ["write", "--idle-exit", "8", "--quiet"], cwd=ROOT, check=True,
                   stdout=(work / "writer.log").open("a"), stderr=subprocess.STDOUT)
    subprocess.run(py + ["mirror"], cwd=ROOT, check=True, stdout=(work / "mirror.log").open("a"),
                   stderr=subprocess.STDOUT)
    catch_up = caught_up

    report = checks.run(truth_path, kafka=True, source=True, points=6)
    (work / "verify.json").write_text(report.json())
    result = RunResult(seed=seed, started=dt.datetime.now(dt.UTC).isoformat(timespec="seconds"),
                       traffic_seconds=seconds, faults=done,
                       starts={k: p.starts for k, p in procs.items()}, catch_up_seconds=round(catch_up, 1),
                       ok=report.ok, promises=[asdict(p) for p in report.promises],
                       traffic_end=round(traffic_end - started, 1), samples=samples)
    (out / f"seed-{seed}.json").write_text(json.dumps(asdict(result), indent=2, default=str))
    log(report.text())
    _drop_slot(Lab(), "chaos")
    return result


def _sample_loop(samples: list[dict], started: float, stop: threading.Event) -> None:
    """Once a second: how far behind capture, the writer and each mirror are."""
    from .status import Sampler

    sampler = Sampler()
    try:
        while not stop.is_set():
            t0 = time.monotonic()
            st = sampler.sample()
            slot = st.slots.get("chaos", {})
            samples.append({
                "t": round(t0 - started, 2),
                "slot_kb": None if not slot else round(slot["behind_bytes"] / 1024, 1),
                "writer_lag": st.writer_lag_messages,
                "fresh": dict(st.freshness),
                "unreachable": [e.split(":")[0] for e in st.errors],
            })
            stop.wait(max(0.0, 1 - (time.monotonic() - t0)))
    finally:
        sampler.close()


def inject(kind: str, procs: dict[str, Supervised], crash_next: dict, seed: int) -> None:
    if kind == "kill-capture":
        procs["capture"].kill()
    elif kind == "kill-writer":
        procs["writer"].kill()
    elif kind == "kill-mirror":
        procs["mirror"].kill()
    elif kind == "kill-load":
        procs["load"].kill()
    elif kind == "writer-dies-before-commit":
        crash_next["n"] = 1 + seed % 3
        procs["writer"].kill()
    elif kind == "restart-kafka":
        compose("restart", "kafka")
    elif kind == "restart-source":
        compose("restart", "source")
    elif kind == "restart-catalog":
        compose("restart", "catalog")
    elif kind == "pause-storage":
        compose("pause", "s3")
        time.sleep(5)
        compose("unpause", "s3")


def _wait_for_capture(lab_: Lab, slot: str, timeout: float = 120) -> None:
    import psycopg

    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with psycopg.connect(lab_.source_dsn, connect_timeout=3) as conn, conn.cursor() as cur:
                cur.execute("select pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn) "
                            "from pg_replication_slots where slot_name = %s", (slot,))
                row = cur.fetchone()
                if row and row[0] is not None and row[0] < 64 * 1024:
                    return
        except psycopg.OperationalError:
            pass
        time.sleep(1)


def _drop_slot(lab_: Lab, slot: str) -> None:
    import psycopg

    with psycopg.connect(lab_.source_dsn, autocommit=True) as conn, conn.cursor() as cur:
        cur.execute("select pg_drop_replication_slot(slot_name) from pg_replication_slots where slot_name = %s",
                    (slot,))


def summary(results: list[dict]) -> str:
    lines = ["# Chaos runs", "",
             "Each run sends traffic with schema changes through the whole pipeline for a minute while a seeded "
             "random schedule of faults hits it and lake maintenance (compaction, snapshot expiry, orphan file "
             "deletion) runs the whole time, then drains and checks every promise with `lakeshore verify`. "
             "Rerun any of them with `lakeshore chaos --seeds <seed>`.", "",
             "| seed | faults injected | restarts (capture / writer / mirror / load) | catch up | verify |",
             "|---|---|---|---|---|"]
    for r in sorted(results, key=lambda r: r["seed"]):
        kinds = ", ".join(f["kind"] for f in r["faults"])
        s = r["starts"]
        restarts = " / ".join(str(s.get(k, 1) - 1) for k in ("capture", "writer", "mirror", "load"))
        verdict = "every promise holds" if r["ok"] else "BROKEN: " + ", ".join(
            p["name"] for p in r["promises"] if not p["ok"])
        lines.append(f"| {r['seed']} | {kinds} | {restarts} | {r['catch_up_seconds']}s | {verdict} |")
    lines += ["", "## What the last run checked", ""]
    last = max(results, key=lambda r: r["seed"])
    for p in last["promises"]:
        lines.append(f"- **{p['name']}**: {p['detail']}")
    return "\n".join(lines) + "\n"
