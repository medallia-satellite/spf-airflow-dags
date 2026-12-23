"""Cost Observability: a Kafka cluster's daily usage per tenant.

The brokers only know topics, so usage is measured per topic (``kafka_topic_usage.sql``) and each topic is
then split between its tenants with the metrics the teams publish (``kafka_topic_tenants.sql``):

- a topic with one ``topic_owner`` goes entirely to it;
- a shared topic is split by ``payload_bytes``, or by ``operations`` if there are no bytes. Storage only
  looks at what was produced, since consuming doesn't store anything;
- a topic nobody publishes metrics for, internal ones included, goes to ``tenant_id = 0``.

Nothing here imports Airflow, so it can be unit tested on its own.
"""

import logging
from collections import defaultdict
from typing import Any, Dict, List, Tuple

from cost_obs.rungs import UNATTRIBUTED_TENANT_ID

log = logging.getLogger(__name__)

TOPIC_USAGE_COLUMNS = ["topic", "fetch_requests", "traffic_bytes", "storage_gib", "size_snapshots"]
TOPIC_TENANTS_COLUMNS = ["topic", "tenant_id", "operation", "metric", "value"]
UNKNOWN_TENANT = "unknown"

Shares = Dict[int, float]  # tenant_id -> share of a topic; they add up to 1


def split_topics(topic_usage: List[Dict[str, Any]], topic_tenants: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Return one ``{"tenant_id", "fetch_requests", "traffic_bytes", "storage_gib"}`` per tenant.

    The columns add up to the same totals as in ``topic_usage``: nothing is lost in the split.
    """
    published = defaultdict(list)
    not_numeric = set()
    for row in topic_tenants:
        tenant_id = _tenant_id(row["tenant_id"])
        if tenant_id == UNATTRIBUTED_TENANT_ID and row["tenant_id"] != UNKNOWN_TENANT:
            not_numeric.add(row["tenant_id"])
        published[row["topic"]].append({**row, "tenant_id": tenant_id})
    if not_numeric:
        log.warning("Not Tenant Registry ids, counted as tenant_id 0: %s", sorted(not_numeric))

    tenants = defaultdict(lambda: {"fetch_requests": 0.0, "traffic_bytes": 0.0, "storage_gib": 0.0})
    for topic in topic_usage:
        activity, stored = _topic_shares(topic["topic"], published.get(topic["topic"], []))
        for tenant_id, share in activity.items():
            tenants[tenant_id]["fetch_requests"] += topic["fetch_requests"] * share
            tenants[tenant_id]["traffic_bytes"] += topic["traffic_bytes"] * share
        for tenant_id, share in stored.items():
            tenants[tenant_id]["storage_gib"] += topic["storage_gib"] * share

    measured = {topic["topic"] for topic in topic_usage}
    log.info("%d topics, %d of them with tenant metrics", len(measured), len(measured & set(published)))
    if set(published) - measured:
        log.warning("Tenant metrics for topics the brokers don't report: %s", sorted(set(published) - measured))
    return [{"tenant_id": tenant_id, **usage} for tenant_id, usage in sorted(tenants.items())]


def _tenant_id(label: str) -> int:
    """The label as a Tenant Registry id; 0 for ``unknown``, a missing label or anything that isn't a number."""
    return int(label) if label.isascii() and label.isdigit() else UNATTRIBUTED_TENANT_ID


def _topic_shares(topic: str, rows: List[Dict[str, Any]]) -> Tuple[Shares, Shares]:
    """How a topic's activity and its storage split between tenants."""
    owners = {row["tenant_id"] for row in rows if row["metric"] == "topic_owner" and row["value"] > 0}
    if len(owners) == 1:
        owner = {owners.pop(): 1.0}
        return owner, owner
    if owners:
        log.warning("Topic %s has several owners %s; splitting it as a shared topic", topic, sorted(owners))
    produced = [row for row in rows if row["operation"] == "produce"]
    activity = _shares(rows, "payload_bytes") or _shares(rows, "operations") or {UNATTRIBUTED_TENANT_ID: 1.0}
    # Nothing produced that day: what's stored is older, so the day's activity is the best guess.
    stored = _shares(produced, "payload_bytes") or _shares(produced, "operations") or activity
    return activity, stored


def _shares(rows: List[Dict[str, Any]], metric: str) -> Shares:
    """Each tenant's share of ``metric``; empty if there's none."""
    values = defaultdict(float)
    for row in rows:
        if row["metric"] == metric:
            values[row["tenant_id"]] += row["value"]
    total = sum(values.values())
    return {tenant_id: value / total for tenant_id, value in values.items()} if total else {}
