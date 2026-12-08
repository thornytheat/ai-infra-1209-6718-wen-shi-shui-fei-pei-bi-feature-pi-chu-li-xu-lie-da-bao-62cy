"""Welford single-pass online variance and zero-safe imbalance metrics."""

from __future__ import annotations

import math
from typing import Any

from fertigation_feats.soil_welford_norm.contracts import (
    SUBSTRATE_CHANNELS,
    ChannelStats,
    NormalizedSubstratePoint,
    StreamBalanceMetrics,
    WelfordNormResult,
)


class OnlineWelfordAccumulator:
    """Numerically stable single-pass Welford mean and variance tracker."""

    def __init__(self, channel: str, eps: float = 1e-8) -> None:
        self.channel = channel
        self.eps = max(1e-12, float(eps))
        self.count = 0
        self.mean = 0.0
        self.m2 = 0.0

    def update(self, value: float | None) -> None:
        if value is None or not math.isfinite(value):
            return
        x = float(value)
        self.count += 1
        delta = x - self.mean
        self.mean += delta / self.count
        delta2 = x - self.mean
        self.m2 += delta * delta2

    def finalize(self) -> ChannelStats:
        if self.count == 0:
            return ChannelStats(
                channel=self.channel,
                count=0,
                mean=0.0,
                variance=0.0,
                std_safe=math.sqrt(self.eps),
                is_zero_variance=True,
                is_empty=True,
            )
        raw_var = self.m2 / self.count
        variance = max(0.0, raw_var)
        std_safe = math.sqrt(variance + self.eps)
        is_zero_var = variance <= 1e-15
        return ChannelStats(
            channel=self.channel,
            count=self.count,
            mean=self.mean,
            variance=variance,
            std_safe=std_safe,
            is_zero_variance=is_zero_var,
            is_empty=False,
        )


def compute_safe_alert_metrics(
    truth_flags: list[bool],
    pred_flags: list[bool],
) -> StreamBalanceMetrics:
    """Compute precision/recall/F1 safely even when positive bucket is empty (0/0 -> 0.0)."""
    total = min(len(truth_flags), len(pred_flags))
    if total == 0:
        return StreamBalanceMetrics(
            total_count=0,
            positive_count=0,
            predicted_positive_count=0,
            precision=0.0,
            recall=0.0,
            f1=0.0,
            empty_positive_bucket=True,
            status="EMPTY_EVAL_STREAM",
        )

    tp = 0
    fp = 0
    fn = 0
    positives = 0
    pred_positives = 0
    for y_true, y_pred in zip(truth_flags[:total], pred_flags[:total]):
        if y_true:
            positives += 1
        if y_pred:
            pred_positives += 1
        if y_true and y_pred:
            tp += 1
        elif y_pred and not y_true:
            fp += 1
        elif y_true and not y_pred:
            fn += 1

    precision = (tp / (tp + fp)) if (tp + fp) > 0 else 0.0
    recall = (tp / (tp + fn)) if (tp + fn) > 0 else 0.0
    f1 = (2.0 * precision * recall / (precision + recall)) if (precision + recall) > 0 else 0.0
    empty_pos = positives == 0
    status = "EMPTY_POSITIVE_BUCKET" if empty_pos else "BALANCED_EVAL_OK"

    return StreamBalanceMetrics(
        total_count=total,
        positive_count=positives,
        predicted_positive_count=pred_positives,
        precision=round(precision, 6),
        recall=round(recall, 6),
        f1=round(f1, 6),
        empty_positive_bucket=empty_pos,
        status=status,
    )


def normalize_substrate_stream(
    bench_id: str,
    records: list[dict[str, Any]],
    eps: float = 1e-8,
) -> WelfordNormResult:
    """Normalize substrate channels with single-sample causal Welford statistics."""
    accumulators = {ch: OnlineWelfordAccumulator(ch, eps=eps) for ch in SUBSTRATE_CHANNELS}
    for rec in records:
        for ch in SUBSTRATE_CHANNELS:
            val = rec.get(ch)
            if val is not None and not isinstance(val, bool):
                accumulators[ch].update(float(val))

    stats_by_ch = {ch: acc.finalize() for ch, acc in accumulators.items()}
    zero_var_channels = tuple(
        sorted(ch for ch, st in stats_by_ch.items() if st.is_zero_variance)
    )

    if not records:
        empty_metrics = compute_safe_alert_metrics([], [])
        return WelfordNormResult(
            bench_id=bench_id,
            sample_count=0,
            channel_stats=stats_by_ch,
            points=(),
            status="EMPTY_STREAM",
            alert_metrics=empty_metrics,
        )

    points: list[NormalizedSubstratePoint] = []
    truth_alerts: list[bool] = []
    pred_alerts: list[bool] = []
    for rec in records:
        z_scores: dict[str, float] = {}
        for ch in SUBSTRATE_CHANNELS:
            st = stats_by_ch[ch]
            raw_val = rec.get(ch)
            if (
                st.is_empty
                or raw_val is None
                or isinstance(raw_val, bool)
                or not math.isfinite(float(raw_val))
            ):
                z_scores[ch] = 0.0
            elif st.is_zero_variance:
                z_scores[ch] = 0.0
            else:
                z_scores[ch] = (float(raw_val) - st.mean) / st.std_safe

        points.append(
            NormalizedSubstratePoint(
                event_id=str(rec.get("event_id", "")),
                z_scores=z_scores,
                zero_variance_channels=zero_var_channels,
            )
        )
        truth_alerts.append(bool(rec.get("osmotic_bin") == "hyper"))
        pred_alerts.append(abs(z_scores.get("ec_ms_cm", 0.0)) >= 1.5)

    alert_metrics = compute_safe_alert_metrics(truth_alerts, pred_alerts)
    any_zero_var = any(st.is_zero_variance and not st.is_empty for st in stats_by_ch.values())
    status = "ZERO_VARIANCE_CLAMPED" if any_zero_var else "WELFORD_NORMALIZED"

    return WelfordNormResult(
        bench_id=bench_id,
        sample_count=len(records),
        channel_stats=stats_by_ch,
        points=tuple(points),
        status=status,
        alert_metrics=alert_metrics,
    )
