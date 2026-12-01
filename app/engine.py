"""ECMP 桶表引擎：五元组哈希、流钉桶、带约束的权重调整与自动重试切表。

核心规则：
- 64 个 ECMP 桶，交换机按 IPv4 五元组哈希定桶，同桶共用一个上联出口；
- 一条流的桶与出口在首包时确定并钉住，续包始终走首包出口，与后续切表无关；
- 权重调整只能迁移当前没有活动流的空桶；
- 必须一次凑齐所有上联的目标份额才原子切表，否则维持现行表并登记等待；
- 桶占用发生变化（流结束 / 空桶迎来新流）后，若存在等待中的调整则自动重试；
- 新的有效目标会替换等待中的调整，旧目标立即失效。

性能设计（活动流规模无关化）：
- ``occupancy`` 维护每桶活动流计数，首包 / 结束流判空为 O(1)，不再扫描全量流；
- ``empty_by_uplink`` 维护每个上联名下的空桶集合，试算 / 提交 / 自动重试
  的空桶检查只涉及固定 64 个桶，工作量不随活动流总数增长；
- ``FlowRecord`` 不可变，快照在锁内只抓取同一时点的引用与计数拷贝，
  逐条整理活动流明细（``as_dict``）放到锁外，不阻塞试流与调权。
"""

from __future__ import annotations

import hashlib
import threading
import time
from dataclasses import dataclass, replace
from typing import Dict, List, Optional, Tuple

BUCKET_COUNT = 64
UPLINKS: Tuple[str, ...] = ("uplink1", "uplink2", "uplink3")
EVENT_LIMIT = 100

# 五元组规范化键：(src_ip, dst_ip, src_port, dst_port, protocol)
FlowKey = Tuple[str, str, int, int, int]


def make_flow_key(
    src_ip: str, dst_ip: str, src_port: int, dst_port: int, protocol: int
) -> FlowKey:
    return (str(src_ip), str(dst_ip), int(src_port), int(dst_port), int(protocol))


def hash_bucket(key: FlowKey) -> int:
    """按 IPv4 五元组做稳定哈希，取模落入 64 个桶。"""
    src_ip, dst_ip, src_port, dst_port, protocol = key
    raw = f"{protocol}:{src_ip}:{src_port}->{dst_ip}:{dst_port}".encode("utf-8")
    digest = hashlib.sha256(raw).hexdigest()
    return int(digest, 16) % BUCKET_COUNT


@dataclass(frozen=True)
class FlowRecord:
    """不可变的流记录；续包等更新通过替换整个对象完成，快照可安全在锁外读取。"""

    key: FlowKey
    bucket: int
    uplink: str
    created_at: float
    packets: int = 1
    last_seen: float = 0.0

    def as_dict(self) -> dict:
        src_ip, dst_ip, src_port, dst_port, protocol = self.key
        return {
            "src_ip": src_ip,
            "dst_ip": dst_ip,
            "src_port": src_port,
            "dst_port": dst_port,
            "protocol": protocol,
            "bucket": self.bucket,
            "uplink": self.uplink,
            "packets": self.packets,
            "created_at": self.created_at,
            "last_seen": self.last_seen,
        }


class FlowNotFoundError(KeyError):
    """续包 / 结束了一条不存在的流。"""


class ECMPEngine:
    def __init__(self) -> None:
        self._lock = threading.RLock()
        # 初始按轮询分配：64 = 22 + 21 + 21
        self.table: List[str] = [
            UPLINKS[i % len(UPLINKS)] for i in range(BUCKET_COUNT)
        ]
        self.flows: Dict[FlowKey, FlowRecord] = {}
        # 每桶当前活动流数：桶判空 O(1)，与活动流总数无关
        self.occupancy: List[int] = [0] * BUCKET_COUNT
        # 每个上联名下当前的空桶集合：试算只在固定 64 桶范围内工作
        self.empty_by_uplink: Dict[str, set] = {u: set() for u in UPLINKS}
        for bucket, uplink in enumerate(self.table):
            self.empty_by_uplink[uplink].add(bucket)
        # 每个上联当前持有的桶数，切表时增量维护，避免每次试算重扫桶表
        self.uplink_counts: Dict[str, int] = {u: 0 for u in UPLINKS}
        for uplink in self.table:
            self.uplink_counts[uplink] += 1
        # 等待中的调整目标；None 表示没有待处理调整
        self.pending: Optional[dict] = None
        self.events: List[dict] = []

    # ------------------------------------------------------------------ 事件
    def _log(self, event_type: str, message: str, detail: Optional[dict] = None) -> None:
        self.events.append(
            {
                "time": time.time(),
                "type": event_type,
                "message": message,
                "detail": detail or {},
            }
        )
        if len(self.events) > EVENT_LIMIT:
            del self.events[: len(self.events) - EVENT_LIMIT]

    # ------------------------------------------------------------- 占用统计
    def _is_bucket_empty_locked(self, bucket: int) -> bool:
        """单桶判空：O(1) 计数查询，不随活动流总数增长。"""
        return self.occupancy[bucket] == 0

    def _current_counts_locked(self) -> Dict[str, int]:
        return dict(self.uplink_counts)

    # ----------------------------------------------------------- 试算新表
    def _compute_plan_locked(self, targets: Dict[str, int]) -> dict:
        """根据目标份额计算迁移方案；不修改任何状态。

        可行性条件：每个需要让出桶的上联，其名下当前的空桶数都不少于让出席位。
        空桶直接取自 ``empty_by_uplink`` 集合，只覆盖固定 64 个桶，
        工作量与活动流总数无关。
        """
        current = self._current_counts_locked()

        needs_out = {u: max(0, current[u] - targets[u]) for u in UPLINKS}
        needs_in = {u: max(0, targets[u] - current[u]) for u in UPLINKS}

        empty_buckets: Dict[str, List[int]] = {
            u: sorted(self.empty_by_uplink[u]) for u in UPLINKS
        }

        shortfall = {
            u: max(0, needs_out[u] - len(empty_buckets[u])) for u in UPLINKS
        }
        feasible = all(value == 0 for value in shortfall.values())

        per_uplink = []
        for u in UPLINKS:
            per_uplink.append(
                {
                    "uplink": u,
                    "current": current[u],
                    "target": targets[u],
                    "need_out": needs_out[u],
                    "empty_available": len(empty_buckets[u]),
                    "shortfall": shortfall[u],
                    "need_in": needs_in[u],
                }
            )

        migrations: List[dict] = []
        if feasible:
            # 从每个让出席位的上联按桶号从小到大取空桶，保证结果确定可复现
            freed: List[int] = []
            for u in UPLINKS:
                chosen = empty_buckets[u][: needs_out[u]]
                for bucket in chosen:
                    freed.append(bucket)
                    migrations.append(
                        {"bucket": bucket, "from_uplink": u, "to_uplink": None}
                    )
            # 按桶号顺序交给需要迁入的上联，依次填满各自份额
            freed.sort()
            migration_by_bucket = {m["bucket"]: m for m in migrations}
            cursor = 0
            for u in UPLINKS:
                for _ in range(needs_in[u]):
                    bucket = freed[cursor]
                    cursor += 1
                    migration_by_bucket[bucket]["to_uplink"] = u
            assert cursor == len(freed)

        return {
            "feasible": feasible,
            "targets": dict(targets),
            "current": current,
            "per_uplink": per_uplink,
            "shortfall": shortfall,
            "total_shortfall": sum(shortfall.values()),
            "migrations": migrations,
        }

    def _try_apply_pending_locked(self) -> Optional[dict]:
        """存在等待中的调整时重试；可行则原子切表并清空等待。"""
        if self.pending is None:
            return None
        targets = self.pending["targets"]
        plan = self._compute_plan_locked(targets)
        if not plan["feasible"]:
            self.pending["last_attempt_at"] = time.time()
            return plan

        # 原子切表：被迁走的桶在可行性保证下必为空桶，同步维护索引结构
        for migration in plan["migrations"]:
            bucket = migration["bucket"]
            old_uplink = migration["from_uplink"]
            new_uplink = migration["to_uplink"]
            assert self.occupancy[bucket] == 0
            self.table[bucket] = new_uplink
            self.empty_by_uplink[old_uplink].discard(bucket)
            self.empty_by_uplink[new_uplink].add(bucket)
            self.uplink_counts[old_uplink] -= 1
            self.uplink_counts[new_uplink] += 1
        self.pending = None
        self._log(
            "adjustment_applied",
            "目标份额已一次凑齐，桶表切换完成",
            {"targets": targets, "migrations": plan["migrations"]},
        )
        plan["applied"] = True
        return plan

    # ------------------------------------------------------------- 对外操作
    def dry_run(self, targets: Dict[str, int]) -> dict:
        with self._lock:
            plan = self._compute_plan_locked(targets)
            plan["applied"] = False
            return plan

    def submit_adjustment(self, targets: Dict[str, int]) -> dict:
        """提交新目标。有效目标立即替换旧的等待项，并立刻尝试切表。"""
        with self._lock:
            replaced = self.pending is not None
            self.pending = {"targets": dict(targets), "submitted_at": time.time()}
            if replaced:
                self._log(
                    "adjustment_replaced",
                    "新的有效目标已替换等待中的调整，旧目标失效",
                    {"targets": dict(targets)},
                )
            else:
                self._log(
                    "adjustment_submitted",
                    "收到权重调整目标",
                    {"targets": dict(targets)},
                )
            plan = self._try_apply_pending_locked()
            assert plan is not None
            return {
                "applied": plan["feasible"],
                "replaced_pending": replaced,
                "plan": plan,
            }

    def send_first_packet(self, key: FlowKey) -> dict:
        """首包：新流按现行表定桶并钉住；已存在的流返回其钉住信息。"""
        with self._lock:
            now = time.time()
            existing = self.flows.get(key)
            if existing is not None:
                existing = replace(
                    existing,
                    packets=existing.packets + 1,
                    last_seen=now,
                )
                self.flows[key] = existing
                return {
                    "kind": "first_packet",
                    "reused_existing_flow": True,
                    "flow": existing.as_dict(),
                }

            bucket = hash_bucket(key)
            uplink = self.table[bucket]
            was_empty = self._is_bucket_empty_locked(bucket)
            record = FlowRecord(
                key=key,
                bucket=bucket,
                uplink=uplink,
                created_at=now,
                packets=1,
                last_seen=now,
            )
            self.flows[key] = record
            self.occupancy[bucket] += 1
            if was_empty:
                # 空桶被占用：从上联空桶集合摘除，试算立即视其为不可迁
                self.empty_by_uplink[uplink].discard(bucket)
            self._log(
                "flow_created",
                f"新流进入桶 {bucket}，出口 {uplink}",
                {"bucket": bucket, "uplink": uplink},
            )

            retry_plan = None
            if was_empty and self.pending is not None:
                # 占用变化：空桶被占，等待中的方案可能因此凑不齐，需自动重试复核
                retry_plan = self._try_apply_pending_locked()
            return {
                "kind": "first_packet",
                "reused_existing_flow": False,
                "flow": record.as_dict(),
                "retry_result": self._retry_summary(retry_plan),
            }

    def send_continuation_packet(self, key: FlowKey) -> dict:
        """续包：流必须已存在；始终返回首包钉住的桶与出口。"""
        with self._lock:
            record = self.flows.get(key)
            if record is None:
                raise FlowNotFoundError(key)
            record = replace(
                record,
                packets=record.packets + 1,
                last_seen=time.time(),
            )
            self.flows[key] = record
            return {
                "kind": "continuation_packet",
                "flow": record.as_dict(),
            }

    def end_flow(self, key: FlowKey) -> dict:
        """结束指定流；若桶因此变空且有等待中的调整，自动重试切表。"""
        with self._lock:
            record = self.flows.pop(key, None)
            if record is None:
                raise FlowNotFoundError(key)
            bucket = record.bucket
            self.occupancy[bucket] -= 1
            became_empty = self._is_bucket_empty_locked(bucket)
            if became_empty:
                # 有活动流的桶不可能被迁走，record.uplink 必为当前桶表出口
                self.empty_by_uplink[record.uplink].add(bucket)
            self._log(
                "flow_ended",
                f"流结束，离开桶 {bucket}（出口 {record.uplink}）",
                {"bucket": bucket, "became_empty": became_empty},
            )
            retry_plan = None
            if became_empty and self.pending is not None:
                # 最后一条流离开：若正好凑齐等待目标所需空桶，
                # 在本次结束请求返回前完成整张桶表切换并清掉等待项
                retry_plan = self._try_apply_pending_locked()
            return {
                "kind": "flow_ended",
                "ended_flow": record.as_dict(),
                "bucket_became_empty": became_empty,
                "retry_result": self._retry_summary(retry_plan),
            }

    @staticmethod
    def _retry_summary(plan: Optional[dict]) -> Optional[dict]:
        if plan is None:
            return None
        return {
            "applied": plan["feasible"],
            "total_shortfall": plan["total_shortfall"],
            "shortfall": plan["shortfall"],
            "migrations": plan["migrations"],
        }

    # ---------------------------------------------------------------- 快照
    def _pending_view_locked(self) -> Optional[dict]:
        if self.pending is None:
            return None
        plan = self._compute_plan_locked(self.pending["targets"])
        return {
            "targets": dict(self.pending["targets"]),
            "submitted_at": self.pending["submitted_at"],
            "last_attempt_at": self.pending.get("last_attempt_at"),
            "feasible": plan["feasible"],
            "total_shortfall": plan["total_shortfall"],
            "per_uplink": plan["per_uplink"],
        }

    def snapshot(self) -> dict:
        """全量状态快照。

        活动流、计包、每桶出口与占用数、等待项、事件都在同一次持锁期间抓取，
        严格对应同一时点；锁内只做引用 / 定长数组的浅拷贝（与活动流总数成线性
        但仅为指针拷贝），逐条 ``as_dict`` 明细整理放到锁外，因此整理期间
        试流与调权仍可完成，持续试流时也能取到完整且自洽的状态。
        """
        with self._lock:
            table = list(self.table)
            occupancy = list(self.occupancy)
            # FlowRecord 不可变，锁外整理明细不会读到中间态
            flow_records = list(self.flows.values())
            counts = self._current_counts_locked()
            pending_view = self._pending_view_locked()
            events = list(reversed(self.events))

        flows = [record.as_dict() for record in flow_records]
        buckets = [
            {
                "index": i,
                "uplink": table[i],
                "active_flows": occupancy[i],
            }
            for i in range(BUCKET_COUNT)
        ]

        return {
            "bucket_count": BUCKET_COUNT,
            "uplinks": list(UPLINKS),
            "counts": counts,
            "buckets": buckets,
            "active_flows": flows,
            "pending": pending_view,
            "events": events,
        }
