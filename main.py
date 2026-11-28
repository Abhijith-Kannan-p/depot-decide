"""depot-decide: the Condense transform that decides who charges, where and why.

In plain terms:
  1. Reads the per-bus / charger / grid STATE documents that depot-state writes.
  2. Feeds them to core.decide.DecisionEngine, which every minute of event time
     produces one decision document: the charging plan with a reason code per
     bus, buses at risk, a first-come-first-served counterfactual, and the
     depot's resilience headroom.
  3. Writes each decision to DECISIONS_TOPIC. Anything unreadable goes to
     DEAD_TOPIC with the reason.

Delivery is at-least-once, and decisions are full snapshots, so a repeat after
a restart is harmless. Secrets (SASL_PASSWORD) come from masked ENVs and are
never logged.
"""
from __future__ import annotations

import json
import logging
import os
import signal
import sys
import time
from dataclasses import dataclass
from typing import Callable, List, Mapping, Optional, Protocol

from core.decide import DecisionEngine
from core.kafkaio import Conn, KafkaSink, KafkaSource, conn_from_env

log = logging.getLogger("depot-decide")


class ConfigError(ValueError):
    """Raised with a list of every problem, so one deploy attempt finds them all."""


@dataclass(frozen=True)
class Config:
    conn: Conn
    input_topic: str
    decisions_topic: str
    dead_topic: str
    group_id: str = "chameleon_depot_decide"
    offset_reset: str = "earliest"
    decide_every_s: float = 60.0
    project_every_s: float = 300.0
    headroom_every_s: float = 900.0
    default_cap_kw: float = 380.0
    stats_every_s: float = 15.0
    max_messages: int = 0

    @staticmethod
    def from_env(env: Mapping[str, str]) -> "Config":
        problems: List[str] = []
        conn = conn_from_env(env, problems)

        def get(name: str, default: str = "") -> str:
            return env.get(name, default).strip()

        def need(name: str) -> str:
            v = get(name)
            if not v:
                problems.append(f"{name} is required")
            return v

        def num(name: str, default: float, lo: float, hi: float, cast=float):
            raw = get(name)
            if raw == "":
                return cast(default)
            try:
                v = cast(raw)
            except ValueError:
                problems.append(f"{name}={raw!r} is not a number")
                return cast(default)
            if not (lo <= v <= hi):
                problems.append(f"{name}={v} outside [{lo}, {hi}]")
            return v

        topics = [need("INPUT_TOPIC"), need("DECISIONS_TOPIC"), need("DEAD_TOPIC")]
        reset = get("OFFSET_RESET", "earliest").lower()
        if reset not in ("earliest", "latest"):
            problems.append(f"OFFSET_RESET={reset!r} must be earliest or latest")
        cfg = Config(
            conn=conn, input_topic=topics[0], decisions_topic=topics[1], dead_topic=topics[2],
            group_id=get("GROUP_ID", "chameleon_depot_decide"), offset_reset=reset,
            decide_every_s=num("DECIDE_EVERY_S", 60.0, 1.0, 86400.0),
            project_every_s=num("PROJECT_EVERY_S", 300.0, 1.0, 86400.0),
            headroom_every_s=num("HEADROOM_EVERY_S", 900.0, 1.0, 86400.0),
            default_cap_kw=num("DEFAULT_CAP_KW", 380.0, 0.0, 1e6),
            stats_every_s=num("STATS_EVERY_S", 15.0, 1.0, 86400.0),
            max_messages=num("MAX_MESSAGES", 0, 0, 10**12, int))
        if problems:
            raise ConfigError("; ".join(problems))
        return cfg

    def safe_summary(self) -> str:
        return (f"in={self.input_topic} decisions={self.decisions_topic} dead={self.dead_topic} "
                f"group={self.group_id} reset={self.offset_reset} decide_every={self.decide_every_s}s "
                f"project_every={self.project_every_s}s headroom_every={self.headroom_every_s}s "
                f"protocol={self.conn.security_protocol}")


class Source(Protocol):
    def poll(self, timeout: float) -> Optional[bytes]: ...
    def close(self) -> None: ...


class Sink(Protocol):
    def send(self, topic: str, key: str, value: bytes) -> None: ...
    def flush(self) -> None: ...


def run(cfg: Config, source: Source, sink: Sink, engine: Optional[DecisionEngine] = None,
        should_stop: Callable[[], bool] = lambda: False,
        clock: Callable[[], float] = time.monotonic) -> DecisionEngine:
    engine = engine or DecisionEngine(decide_every_s=cfg.decide_every_s,
                                      project_every_s=cfg.project_every_s,
                                      headroom_every_s=cfg.headroom_every_s,
                                      default_cap_kw=cfg.default_cap_kw)
    log.info("starting: %s", cfg.safe_summary())
    seen, last_stats, bad_seen = 0, clock(), 0
    while not should_stop():
        raw = source.poll(1.0)
        if raw is not None:
            seen += 1
            try:
                outs = engine.process(raw)
            except Exception:                         # one bad message must never stop the stream
                log.exception("engine failed on one message")
                sink.send(cfg.dead_topic, "decide-error",
                          json.dumps({"reason": "decide engine error"}).encode())
                outs = []
            if engine.count.bad > bad_seen:
                bad_seen = engine.count.bad
                text = raw.decode("utf-8", "replace")[:2000] if isinstance(raw, bytes) else str(raw)[:2000]
                sink.send(cfg.dead_topic, "unreadable-state",
                          json.dumps({"reason": "decide: unreadable state document", "raw": text}).encode())
            for key, value in outs:
                sink.send(cfg.decisions_topic, key, value)
        now = clock()
        if now - last_stats >= cfg.stats_every_s:
            last_stats = now
            c = engine.count
            avg = c.compute_ms / c.decisions if c.decisions else 0.0
            log.info("stats: read=%d decisions=%d projections=%d headrooms=%d bad=%d avg_decision_ms=%.1f buses=%d",
                     seen, c.decisions, c.projections, c.headrooms, c.bad, avg, len(engine.buses))
        if cfg.max_messages and seen >= cfg.max_messages:
            break
    sink.flush()
    source.close()
    c = engine.count
    log.info("stopped: read=%d decisions=%d bad=%d", seen, c.decisions, c.bad)
    return engine


def main(argv: Optional[List[str]] = None) -> int:
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"),
                        format="%(asctime)s %(levelname)s %(name)s %(message)s", stream=sys.stdout)
    try:
        cfg = Config.from_env(os.environ)
    except ConfigError as e:
        log.error("bad configuration: %s", e)
        return 2
    stop = {"flag": False}

    def _stop(*_a):
        stop["flag"] = True
    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    run(cfg, KafkaSource(cfg.conn, cfg.input_topic, cfg.group_id, cfg.offset_reset, "depot-decide"),
        KafkaSink(cfg.conn, "depot-decide"), should_stop=lambda: stop["flag"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
