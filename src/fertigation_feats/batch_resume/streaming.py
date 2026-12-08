"""Streaming telemetry generators, JSONL sources, and tracemalloc peak measurement."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import json
import math
from pathlib import Path
import tracemalloc
from typing import Any, Callable, Iterator, TypeVar

T = TypeVar("T")

BENCH_DECISION_TS = "2026-12-06T08:00:00Z"
BENCH_BENCH_ID = "bench_ec_high_lowvar_10k"
BENCH_ZONE_ID = "zone_a_tomato"
BENCH_CROP_STAGE = "fruiting"


def canonical_digest(payload: Any) -> str:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _iso_utc(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def generate_high_base_low_var_events(
    count: int = 10_000,
    *,
    seed: int = 20261206,
    start_ts: str = "2026-12-06T07:00:00Z",
    step_seconds: float = 0.3,
    base_ec: float = 3.82,
    include_ions: bool = True,
) -> Iterator[dict[str, Any]]:
    """Yield ``count`` deterministic EC readings with a high base and tiny variance.

    The EC channel sits near ``base_ec`` (well inside the physical bounds) with
    sub-0.02 mS/cm perturbations -- the exact high-offset / low-spread regime
    where naive ``E[x^2]-E[x]^2`` cancellation and checkpoint state fidelity
    matter. Events are strictly time-ordered and all precede ``BENCH_DECISION_TS``
    for the default count/step (10000 * 0.3s = 3000s < 3600s).
    """
    rng_state = seed & 0xFFFFFFFF
    start_dt = datetime.strptime(start_ts, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    for i in range(count):
        # Deterministic pseudo-jitter without importing random (keeps output stable
        # across interpreters and avoids any per-event allocation surprise).
        rng_state = (rng_state * 1103515245 + 12345) & 0x7FFFFFFF
        quant = ((rng_state >> 16) % 13 - 6) * 0.0009
        ec = round(base_ec + 0.018 * math.sin(i / 11.0) + quant, 6)
        ph = round(5.92 + 0.012 * math.sin(i / 17.0 + 1.3) + ((i * 5) % 7 - 3) * 0.0012, 6)
        temp = round(21.5 + 0.35 * math.sin(i / 53.0), 4)
        moisture = round(14.8 + 0.22 * math.sin(i / 29.0 + 0.7), 4)
        event: dict[str, Any] = {
            "event_id": f"ec10k-{i:05d}",
            "event_ts": _iso_utc(start_dt + timedelta(seconds=i * step_seconds)),
            "ec_ms_cm": ec,
            "ph": ph,
            "substrate_temp_c": temp,
            "moisture_kpa": moisture,
            "probe_logits": [1.72 + 0.05 * math.sin(i / 41.0), -0.62 + 0.04 * math.cos(i / 37.0)],
            "probe_online": True,
        }
        if include_ions:
            event.update(
                {
                    "nitrate_meq_l": round(12.2 + 0.15 * math.sin(i / 23.0), 4),
                    "phosphate_meq_l": round(1.8 + 0.05 * math.sin(i / 19.0), 4),
                    "potassium_meq_l": round(7.6 + 0.12 * math.sin(i / 13.0), 4),
                    "calcium_meq_l": 8.4,
                    "magnesium_meq_l": 3.1,
                }
            )
        yield event


def build_memory_payload(
    events: list[dict[str, Any]],
    *,
    request_id: str = "req-mem-full-10k",
    decision_ts: str = BENCH_DECISION_TS,
    target_version: str = "v3",
    bench_id: str = BENCH_BENCH_ID,
    zone_id: str = BENCH_ZONE_ID,
    crop_stage: str = BENCH_CROP_STAGE,
    source_version: str = "v3",
) -> dict[str, Any]:
    """Build the standard engine payload wrapping a materialized event list."""
    return {
        "request_id": request_id,
        "decision_ts": decision_ts,
        "target_version": target_version,
        "benches": [
            {
                "bench_id": bench_id,
                "zone_id": zone_id,
                "crop_stage": crop_stage,
                "schema_version": source_version,
                "events": events,
            }
        ],
    }


def write_events_jsonl(events: Iterator[dict[str, Any]] | list[dict[str, Any]], path: Path | str) -> int:
    """Stream events to a JSONL file one dict at a time; return line count."""
    dest = Path(path)
    dest.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with dest.open("w", encoding="utf-8") as fh:
        for event in events:
            fh.write(json.dumps(event, ensure_ascii=False, separators=(",", ":")))
            fh.write("\n")
            count += 1
    return count


def read_events_jsonl(path: Path | str) -> Iterator[dict[str, Any]]:
    with Path(path).open("r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if line:
                yield json.loads(line)


def iter_chunks(items: Iterator[T] | list[T], size: int) -> Iterator[list[T]]:
    """Yield fixed-size lists from an iterable without materializing the whole stream."""
    if size <= 0:
        raise ValueError("chunk size must be positive")
    chunk: list[T] = []
    for item in items:
        chunk.append(item)
        if len(chunk) >= size:
            yield chunk
            chunk = []
    if chunk:
        yield chunk


class TracedPeak:
    """Context manager reporting tracemalloc peak bytes for a measured block."""

    def __init__(self) -> None:
        self.peak_bytes = 0
        self.current_bytes = 0
        self._started_here = False

    def __enter__(self) -> "TracedPeak":
        if not tracemalloc.is_tracing():
            tracemalloc.start(1)
            self._started_here = True
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        current, peak = tracemalloc.get_traced_memory()
        self.current_bytes = current
        self.peak_bytes = peak
        if self._started_here:
            tracemalloc.stop()


def measure_peak_memory(fn: Callable[[], T]) -> tuple[int, T]:
    """Run ``fn`` under a fresh tracemalloc session and return ``(peak_bytes, result)``."""
    with TracedPeak() as meter:
        result = fn()
    return meter.peak_bytes, result


def peak_kib(peak_bytes: int) -> float:
    return round(peak_bytes / 1024.0, 2)
