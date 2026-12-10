from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from yasinql.engine.router import ShardRouter


def collect_metrics(router: ShardRouter) -> dict[str, Any]:
    shard_metrics = [shard.metrics() for shard in router.shards]
    total_queue = sum(m["queue_depth"] for m in shard_metrics)
    total_committed = sum(m["ops_committed_total"] for m in shard_metrics)
    total_failed = sum(m["ops_failed_total"] for m in shard_metrics)
    total_batches = sum(m["batches_total"] for m in shard_metrics)
    total_fallbacks = sum(m["optimistic_fallback_total"] for m in shard_metrics)
    total_wal_bytes = sum(m["wal_bytes"] for m in shard_metrics)

    return {
        "num_shards": len(shard_metrics),
        "queue_depth_total": total_queue,
        "batches_total": total_batches,
        "ops_committed_total": total_committed,
        "ops_failed_total": total_failed,
        "optimistic_fallback_total": total_fallbacks,
        "avg_batch_size": (
            round(total_committed / total_batches, 2) if total_batches > 0 else 0.0
        ),
        "wal_bytes_total": total_wal_bytes,
        "reader_inflight": shard_metrics[0]["reader_inflight"] if shard_metrics else 0,
        "shards": shard_metrics,
    }
