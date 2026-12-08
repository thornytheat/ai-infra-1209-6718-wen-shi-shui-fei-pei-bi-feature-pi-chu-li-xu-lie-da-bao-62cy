"""Point-in-time UTC truncation and iterative Tarjan SCC DAG cycle detection."""

from __future__ import annotations

from collections import deque
from datetime import datetime, timezone
import math

from fertigation_feats.core.fert_wal_store import FertigationDomainError
from fertigation_feats.drip_event_guard.contracts import (
    FUTURE_LABEL_FIELDS,
    DagValidationResult,
    DripEventRaw,
    GuardAuditReport,
    GuardedDripEvent,
)


def parse_utc_timestamp(raw_ts: str) -> tuple[datetime, str, float]:
    """Parse ISO-8601 timestamp with Z or explicit offset and normalize to UTC."""
    text = raw_ts.strip()
    if not text:
        raise FertigationDomainError("FGF_INVALID_TIMESTAMP", "Empty timestamp string")
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError as exc:
        raise FertigationDomainError(
            "FGF_INVALID_TIMESTAMP",
            f"Malformed ISO-8601 timestamp: {raw_ts}",
            {"raw_ts": raw_ts},
        ) from exc
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    utc_str = dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    return dt, utc_str, dt.timestamp()


def _sanitize_metric(value: float | None) -> float | None:
    if value is None:
        return None
    if not math.isfinite(value):
        return None
    return float(value)


def truncate_future_events(
    bench_id: str,
    events: list[DripEventRaw],
    decision_ts: str,
    window_start_ts: str | None = None,
) -> GuardAuditReport:
    """Enforce point-in-time boundary: reject event_ts > decision_ts and strip harvest labels."""
    _, decision_utc, decision_epoch = parse_utc_timestamp(decision_ts)
    start_epoch: float | None = None
    if window_start_ts:
        _, _, start_epoch = parse_utc_timestamp(window_start_ts)
        if start_epoch > decision_epoch:
            raise FertigationDomainError(
                "FGF_INVALID_WINDOW",
                "window_start_ts cannot be later than decision_ts",
                {"window_start_ts": window_start_ts, "decision_ts": decision_ts},
            )

    accepted: list[GuardedDripEvent] = []
    truncated_future: list[str] = []
    truncated_before: list[str] = []
    stripped_total = 0

    for item in events:
        _, ev_utc, ev_epoch = parse_utc_timestamp(item.event_ts)
        if ev_epoch > decision_epoch:
            truncated_future.append(item.event_id or ev_utc)
            continue
        if start_epoch is not None and ev_epoch < start_epoch:
            truncated_before.append(item.event_id or ev_utc)
            continue

        stripped_keys = tuple(sorted(k for k in FUTURE_LABEL_FIELDS if k in item.extra_fields))
        stripped_total += len(stripped_keys)
        accepted.append(
            GuardedDripEvent(
                event_id=item.event_id,
                event_ts_utc=ev_utc,
                event_epoch_s=ev_epoch,
                ec_ms_cm=_sanitize_metric(item.ec_ms_cm),
                ph=_sanitize_metric(item.ph),
                substrate_temp_c=_sanitize_metric(item.substrate_temp_c),
                moisture_kpa=_sanitize_metric(item.moisture_kpa),
                nitrate_meq_l=_sanitize_metric(item.nitrate_meq_l),
                phosphate_meq_l=_sanitize_metric(item.phosphate_meq_l),
                potassium_meq_l=_sanitize_metric(item.potassium_meq_l),
                calcium_meq_l=_sanitize_metric(item.calcium_meq_l),
                magnesium_meq_l=_sanitize_metric(item.magnesium_meq_l),
                osmotic_bin=item.osmotic_bin,
                probe_logits=tuple(float(x) for x in item.probe_logits if math.isfinite(x)),
                probe_online=item.probe_online,
                stripped_label_keys=stripped_keys,
            )
        )

    accepted.sort(key=lambda ev: (ev.event_epoch_s, ev.event_id))
    if not accepted:
        status = "ALL_EVENTS_TRUNCATED" if events else "EMPTY_EVENT_STREAM"
    elif truncated_future:
        status = "FUTURE_LEAKAGE_TRUNCATED"
    else:
        status = "POINT_IN_TIME_CLEAN"

    return GuardAuditReport(
        bench_id=bench_id,
        decision_ts_utc=decision_utc,
        total_input_events=len(events),
        accepted_events=tuple(accepted),
        truncated_future_ids=tuple(truncated_future),
        truncated_before_window_ids=tuple(truncated_before),
        stripped_future_label_count=stripped_total,
        status=status,
    )


def iterative_tarjan_scc(adjacency: dict[str, list[str]]) -> list[list[str]]:
    """Non-recursive Tarjan strongly connected components avoiding recursion limits."""
    all_nodes: set[str] = set(adjacency.keys())
    for deps in adjacency.values():
        all_nodes.update(deps)
    sorted_nodes = sorted(all_nodes)
    graph = {node: sorted(set(adjacency.get(node, []))) for node in sorted_nodes}

    index_counter = 0
    indices: dict[str, int] = {}
    lowlink: dict[str, int] = {}
    on_stack: set[str] = set()
    tarjan_stack: list[str] = []
    sccs: list[list[str]] = []

    for start in sorted_nodes:
        if start in indices:
            continue
        call_stack: list[tuple[str, int]] = [(start, 0)]
        indices[start] = index_counter
        lowlink[start] = index_counter
        index_counter += 1
        tarjan_stack.append(start)
        on_stack.add(start)

        while call_stack:
            node, nbr_idx = call_stack[-1]
            neighbors = graph[node]
            if nbr_idx < len(neighbors):
                call_stack[-1] = (node, nbr_idx + 1)
                nxt = neighbors[nbr_idx]
                if nxt not in indices:
                    indices[nxt] = index_counter
                    lowlink[nxt] = index_counter
                    index_counter += 1
                    tarjan_stack.append(nxt)
                    on_stack.add(nxt)
                    call_stack.append((nxt, 0))
                elif nxt in on_stack:
                    if indices[nxt] < lowlink[node]:
                        lowlink[node] = indices[nxt]
            else:
                call_stack.pop()
                if call_stack:
                    parent = call_stack[-1][0]
                    if lowlink[node] < lowlink[parent]:
                        lowlink[parent] = lowlink[node]
                if lowlink[node] == indices[node]:
                    component: list[str] = []
                    while True:
                        member = tarjan_stack.pop()
                        on_stack.remove(member)
                        component.append(member)
                        if member == node:
                            break
                    sccs.append(sorted(component))
    return sccs


def _extract_cycle_path(component: list[str], adjacency: dict[str, list[str]]) -> tuple[str, ...]:
    comp_set = set(component)
    if len(component) == 1:
        only = component[0]
        return (only, only)
    start = component[0]
    queue: deque[list[str]] = deque([[start]])
    while queue:
        path = queue.popleft()
        cur = path[-1]
        for nxt in sorted(set(adjacency.get(cur, []))):
            if nxt not in comp_set:
                continue
            if nxt == start:
                return tuple(path + [start])
            if nxt not in path:
                queue.append(path + [nxt])
    return tuple(component + [start])


def validate_feature_dag(feature_dag: dict[str, list[str]]) -> DagValidationResult:
    """Detect cycles via iterative Tarjan SCC and compute deterministic Kahn order."""
    all_nodes: set[str] = set(feature_dag.keys())
    for deps in feature_dag.values():
        all_nodes.update(deps)
    normalized = {n: sorted(set(feature_dag.get(n, []))) for n in sorted(all_nodes)}

    sccs = iterative_tarjan_scc(normalized)
    cycles: list[tuple[str, ...]] = []
    for comp in sccs:
        if len(comp) > 1:
            cycles.append(_extract_cycle_path(comp, normalized))
        elif len(comp) == 1:
            node = comp[0]
            if node in normalized.get(node, []):
                cycles.append((node, node))

    if cycles:
        return DagValidationResult(
            acyclic=False,
            topo_order=(),
            cycles=tuple(sorted(cycles)),
            node_count=len(normalized),
        )

    in_degree = {n: 0 for n in normalized}
    dependents: dict[str, list[str]] = {n: [] for n in normalized}
    for node, deps in normalized.items():
        for dep in deps:
            dependents[dep].append(node)
            in_degree[node] += 1

    ready = sorted(n for n, deg in in_degree.items() if deg == 0)
    topo: list[str] = []
    while ready:
        cur = ready.pop(0)
        topo.append(cur)
        for nxt in sorted(dependents[cur]):
            in_degree[nxt] -= 1
            if in_degree[nxt] == 0:
                ready.append(nxt)
                ready.sort()

    return DagValidationResult(
        acyclic=True,
        topo_order=tuple(topo),
        cycles=(),
        node_count=len(normalized),
    )
