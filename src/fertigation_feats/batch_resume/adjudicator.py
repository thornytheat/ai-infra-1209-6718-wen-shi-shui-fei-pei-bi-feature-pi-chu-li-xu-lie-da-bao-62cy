"""Contract-caliber adjudication for checkpointed batch segments.

The adjudicator answers the operational question behind the resume design:
*which already-computed results are still safe to reuse?*

A segment is reusable only when ALL of the following hold:

1. its stored ``config_hash`` equals the caliber the final frame will be stamped
   with (pinned batch caliber, or the currently active contract after a rollback);
2. its structural digest verifies (checkpoint was not torn or tampered with);
3. it belongs to a contiguous usable prefix from segment 0 for its bench, because
   the Welford cumulative state chain is restored from the last prefix checkpoint
   and tail segments are replayed in order.

Anything else is marked ``STALE_CALIBER`` (recipe rollback/upgrade changed the
rules) or ``MISSING_OR_CORRUPT`` and is recomputed under the single chosen
caliber. The final frame therefore always carries exactly one config hash and can
never mix two recipe generations.
"""

from __future__ import annotations

import hashlib
import json
from typing import Any, Iterable

from fertigation_feats.batch_resume.contracts import (
    AdjudicationReport,
    SEGMENT_COMMITTED,
    VERDICT_MISSING_OR_CORRUPT,
    VERDICT_STALE_CALIBER,
    VERDICT_USABLE,
    SegmentVerdict,
)


def compute_segment_digest(
    *,
    batch_id: str,
    bench_id: str,
    segment_index: int,
    start_index: int,
    end_index: int,
    rows_json: str,
    tier_counts: dict[str, int] | None = None,
) -> str:
    """Stable SHA-256 over a segment's identity and spilled rows."""
    canonical = json.dumps(
        {
            "batch_id": batch_id,
            "bench_id": bench_id,
            "segment_index": segment_index,
            "start_index": start_index,
            "end_index": end_index,
            "tier_counts": tier_counts or {},
            "rows_sha256": hashlib.sha256(rows_json.encode("utf-8")).hexdigest(),
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _verify_segment(seg: dict[str, Any]) -> bool:
    try:
        expected = compute_segment_digest(
            batch_id=seg["batch_id"],
            bench_id=seg["bench_id"],
            segment_index=int(seg["segment_index"]),
            start_index=int(seg["start_index"]),
            end_index=int(seg["end_index"]),
            rows_json=seg.get("rows_json", ""),
            tier_counts=seg.get("tier_counts", {}),
        )
    except (KeyError, TypeError, ValueError):
        return False
    return expected == seg.get("segment_digest")


def adjudicate_segments(
    segments: Iterable[dict[str, Any]],
    *,
    batch_id: str,
    caliber_mode: str,
    desired_config_hash: str,
    desired_version_num: int | None = None,
    active_config_hash: str | None = None,
    verify_digests: bool = True,
) -> AdjudicationReport:
    """Verdict every checkpoint and compute the per-bench reuse-prefix boundary."""
    ordered = sorted(
        list(segments),
        key=lambda s: (int(s.get("bench_order", 0)), str(s.get("bench_id", "")), int(s["segment_index"])),
    )
    decisions: list[SegmentVerdict] = []
    # Track contiguous usable prefix per bench.
    prefix_ok: dict[str, bool] = {}
    recompute_from: dict[str, int] = {}
    usable = stale = corrupt = 0

    # First pass: individual verdicts.
    preliminary: dict[str, list[SegmentVerdict]] = {}
    for seg in ordered:
        bench_id = str(seg["bench_id"])
        idx = int(seg["segment_index"])
        stored_hash = str(seg.get("config_hash", ""))
        digest_ok = _verify_segment(seg) if verify_digests else True

        if seg.get("status") == SEGMENT_COMMITTED and not digest_ok:
            verdict = VERDICT_MISSING_OR_CORRUPT
            reason = "SEGMENT_DIGEST_MISMATCH"
        elif stored_hash != desired_config_hash:
            if active_config_hash and stored_hash != active_config_hash:
                reason = "CONTRACT_CALIBER_DRIFTED"
            else:
                reason = "CONTRACT_HASH_MISMATCH"
            verdict = VERDICT_STALE_CALIBER
        elif seg.get("status") != SEGMENT_COMMITTED:
            verdict = VERDICT_MISSING_OR_CORRUPT
            reason = f"SEGMENT_STATUS_{seg.get('status')}"
        else:
            verdict = VERDICT_USABLE
            reason = "CALIBER_MATCH_AND_DIGEST_OK"

        decision = SegmentVerdict(
            bench_id=bench_id,
            segment_index=idx,
            start_index=int(seg["start_index"]),
            end_index=int(seg["end_index"]),
            event_count=int(seg["event_count"]),
            stored_config_hash=stored_hash,
            desired_config_hash=desired_config_hash,
            verdict=verdict,
            reason=reason,
            segment_digest=str(seg.get("segment_digest", "")),
            digest_valid=digest_ok if verify_digests else None,
        )
        decisions.append(decision)
        preliminary.setdefault(bench_id, []).append(decision)
        if verdict == VERDICT_USABLE:
            usable += 1
        elif verdict == VERDICT_STALE_CALIBER:
            stale += 1
        else:
            corrupt += 1

    # Second pass: only a contiguous prefix from index 0 can be reused because
    # the cumulative Welford state chain is restored at the prefix boundary.
    for bench_id, bench_decisions in preliminary.items():
        by_index = {d.segment_index: d for d in bench_decisions}
        max_idx = max(by_index) if by_index else -1
        boundary = 0
        for idx in range(0, max_idx + 1):
            d = by_index.get(idx)
            if d is not None and d.verdict == VERDICT_USABLE:
                boundary = idx + 1
            else:
                break
        # Segments with indices beyond a gap are not reusable either.
        recompute_from[bench_id] = boundary
        prefix_ok[bench_id] = boundary > 0

    drifted = bool(
        active_config_hash
        and desired_config_hash
        and active_config_hash != desired_config_hash
        and caliber_mode == "pinned"
    )
    # Homogeneity guarantee: the orchestrator will only pack frames whose every
    # contributing segment is (re)computed under desired_config_hash.
    homogeneous = True
    return AdjudicationReport(
        batch_id=batch_id,
        caliber_mode=caliber_mode,
        desired_config_hash=desired_config_hash,
        desired_version_num=desired_version_num,
        active_config_hash=active_config_hash,
        contract_drifted=drifted,
        decisions=decisions,
        usable_segments=usable,
        stale_segments=stale,
        corrupt_segments=corrupt,
        recompute_from=recompute_from,
        frame_caliber_homogeneous=homogeneous,
    )


def summarize_adjudication(report: AdjudicationReport) -> dict[str, Any]:
    """Compact JSON-safe summary for CLI/HTTP responses."""
    return report.to_dict()
