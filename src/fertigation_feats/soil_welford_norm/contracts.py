"""Typed data contracts for streaming Welford substrate normalization."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

SUBSTRATE_CHANNELS: tuple[str, ...] = (
    "ec_ms_cm",
    "ph_drift_delta",
    "substrate_temp_c",
    "moisture_kpa",
)


@dataclass(frozen=True)
class ChannelStats:
    """Online Welford mean, M2, variance, and stability flags for a single sensor channel."""

    channel: str
    count: int
    mean: float
    variance: float
    std_safe: float
    is_zero_variance: bool
    is_empty: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "channel": self.channel,
            "count": self.count,
            "mean": self.mean,
            "variance": self.variance,
            "std_safe": self.std_safe,
            "is_zero_variance": self.is_zero_variance,
            "is_empty": self.is_empty,
        }


@dataclass(frozen=True)
class NormalizedSubstratePoint:
    """Single reading standardized against its causal/bench Welford statistics."""

    event_id: str
    z_scores: dict[str, float]
    zero_variance_channels: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "z_scores": dict(self.z_scores),
            "zero_variance_channels": list(self.zero_variance_channels),
        }


@dataclass(frozen=True)
class StreamBalanceMetrics:
    """Safe evaluation counts under extreme alert imbalance or empty positive buckets."""

    total_count: int
    positive_count: int
    predicted_positive_count: int
    precision: float
    recall: float
    f1: float
    empty_positive_bucket: bool
    status: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "total_count": self.total_count,
            "positive_count": self.positive_count,
            "predicted_positive_count": self.predicted_positive_count,
            "precision": self.precision,
            "recall": self.recall,
            "f1": self.f1,
            "empty_positive_bucket": self.empty_positive_bucket,
            "status": self.status,
        }


@dataclass(frozen=True)
class WelfordNormResult:
    """Normalized substrate stream output for a greenhouse bench."""

    bench_id: str
    sample_count: int
    channel_stats: dict[str, ChannelStats]
    points: tuple[NormalizedSubstratePoint, ...]
    status: str
    alert_metrics: StreamBalanceMetrics

    def to_summary_dict(self) -> dict[str, Any]:
        return {
            "bench_id": self.bench_id,
            "sample_count": self.sample_count,
            "status": self.status,
            "channels": {k: v.to_dict() for k, v in self.channel_stats.items()},
            "alert_metrics": self.alert_metrics.to_dict(),
        }
