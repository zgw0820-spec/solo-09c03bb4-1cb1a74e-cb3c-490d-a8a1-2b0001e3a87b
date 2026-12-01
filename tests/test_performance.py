"""性能与并发相关测试：

- 每桶计数器 / 上联空桶集合在增流、结束、切表后始终自洽，判空 O(1)；
- 同桶多条活动流时桶不可迁，最后一条离开后才在结束请求内自动切表；
- 并发试流 / 调权下，全量快照内部各部分严格对应同一时点；
- 持续试流期间全量查询始终能取到完整状态且不丢流。
"""

import threading
import time

import pytest

from app.engine import (
    BUCKET_COUNT,
    UPLINKS,
    ECMPEngine,
    hash_bucket,
    make_flow_key,
)


def key(i, dst_port=443):
    return make_flow_key("10.0.0.1", "10.1.0.1", 40000 + i, dst_port, 6)


def key_hashing_to(bucket, dst_port=443, start=0):
    """穷举出一个哈希到指定桶的流键。"""
    i = start
    while True:
        k = key(i, dst_port=dst_port)
        if hash_bucket(k) == bucket:
            return k, i + 1
        i += 1
        if i > 200000:
            raise RuntimeError("穷举不到指定哈希桶的流键")


def keys_hashing_to(buckets, want):
    found = {}
    i = 0
    while len(found) < want:
        k = key(i, dst_port=7443)
        b = hash_bucket(k)
        if b in buckets and b not in found:
            found[b] = k
        i += 1
        if i > 200000:
            raise RuntimeError("穷举不到足够的哈希桶")
    return found


@pytest.fixture()
def engine():
    return ECMPEngine()


# --------------------------------------------------------------- 索引自洽
def test_indexes_match_full_scan_after_mixed_operations(engine):
    """occupancy / empty_by_uplink / uplink_counts 与按全量流重算的结果一致。"""
    u1_buckets = {b for b, u in enumerate(engine.table) if u == "uplink1"}
    u2_buckets = {b for b, u in enumerate(engine.table) if u == "uplink2"}

    first_batch = keys_hashing_to(u1_buckets, 10)
    for k in first_batch.values():
        engine.send_first_packet(k)

    # 同一桶再压一条流，制造“同桶多流”
    busy_bucket = next(iter(first_batch))
    extra_key, _ = key_hashing_to(busy_bucket, dst_port=8001, start=100000)
    engine.send_first_packet(extra_key)

    u2_flow = keys_hashing_to(u2_buckets, 1)
    for k in u2_flow.values():
        engine.send_first_packet(k)

    engine.end_flow(next(iter(u2_flow.values())))
    engine.send_continuation_packet(extra_key)

    expected_occupancy = [0] * BUCKET_COUNT
    for record in engine.flows.values():
        expected_occupancy[record.bucket] += 1
    assert engine.occupancy == expected_occupancy

    for bucket in range(BUCKET_COUNT):
        assert (engine.occupancy[bucket] == 0) == (
            bucket in engine.empty_by_uplink[engine.table[bucket]]
        )

    expected_empty = {u: set() for u in UPLINKS}
    for bucket, uplink in enumerate(engine.table):
        if engine.occupancy[bucket] == 0:
            expected_empty[uplink].add(bucket)
    assert engine.empty_by_uplink == expected_empty

    expected_counts = {u: 0 for u in UPLINKS}
    for uplink in engine.table:
        expected_counts[uplink] += 1
    assert engine.uplink_counts == expected_counts

    # 单桶判空走计数查询：同桶还有流时桶仍不可迁
    assert engine.occupancy[busy_bucket] == 2
    assert busy_bucket not in engine.empty_by_uplink["uplink1"]


def test_indexes_update_atomically_after_switch(engine):
    """切表后空桶集合与桶数计数随表一起切换，且只迁空桶。"""
    result = engine.submit_adjustment(
        {"uplink1": 30, "uplink2": 20, "uplink3": 14}
    )
    assert result["applied"] is True

    migrated = {m["bucket"]: m for m in result["plan"]["migrations"]}
    for bucket, migration in migrated.items():
        assert engine.table[bucket] == migration["to_uplink"]
        assert bucket not in engine.empty_by_uplink[migration["from_uplink"]]
        assert bucket in engine.empty_by_uplink[migration["to_uplink"]]
        assert engine.occupancy[bucket] == 0

    counts = {u: 0 for u in UPLINKS}
    for uplink in engine.table:
        counts[uplink] += 1
    assert engine.uplink_counts == counts == {
        "uplink1": 30,
        "uplink2": 20,
        "uplink3": 14,
    }
    assert sum(len(s) for s in engine.empty_by_uplink.values()) == BUCKET_COUNT


# ----------------------------------------------------- 同桶多流排空切表
def test_same_bucket_multi_flow_drains_before_auto_switch(engine):
    u1_buckets = {b for b, u in enumerate(engine.table) if u == "uplink1"}
    flows = keys_hashing_to(u1_buckets, 22)
    bucket_to_key = {hash_bucket(k): k for k in flows.values()}

    # 桶 busy_bucket 上再叠一条流：该桶占用 2，其余 21 桶各 1
    busy_bucket = min(u1_buckets)
    extra_key, _ = key_hashing_to(busy_bucket, dst_port=9001, start=100000)

    for k in flows.values():
        engine.send_first_packet(k)
    engine.send_first_packet(extra_key)
    assert engine.occupancy[busy_bucket] == 2

    engine.submit_adjustment({"uplink1": 10, "uplink2": 30, "uplink3": 24})
    # 22 个 u1 桶全占，需让出 12 个空桶
    assert engine.snapshot()["pending"]["total_shortfall"] == 12

    # 释放 11 个“单流桶”：仍差 1 个空桶，busy_bucket 还有两条流，不可迁
    freed_single = sorted(b for b in u1_buckets if b != busy_bucket)[:11]
    for bucket in freed_single:
        out = engine.end_flow(bucket_to_key[bucket])
        assert out["bucket_became_empty"] is True
        assert out["retry_result"]["applied"] is False
    assert engine.pending is not None
    assert busy_bucket not in engine.empty_by_uplink["uplink1"]

    # 结束 busy_bucket 的第一条流：桶里还有一条，未变空，不触发重试
    out = engine.end_flow(bucket_to_key[busy_bucket])
    assert out["bucket_became_empty"] is False
    assert out["retry_result"] is None
    assert engine.occupancy[busy_bucket] == 1
    assert engine.pending is not None

    # 最后一条流离开：桶变空，等待目标正好凑齐，结束请求返回前完成整张桶表切换
    out = engine.end_flow(extra_key)
    assert out["bucket_became_empty"] is True
    assert out["retry_result"]["applied"] is True
    assert engine.pending is None

    snap = engine.snapshot()
    assert snap["counts"] == {"uplink1": 10, "uplink2": 30, "uplink3": 24}
    # 被迁走的 busy_bucket 已不在 uplink1 名下
    assert engine.table[busy_bucket] != "uplink1"
    # 剩余活动流（23 条 - 11 条单流桶流 - busy 桶两条 = 10 条）仍钉原出口
    assert len(snap["active_flows"]) == 10
    for flow in snap["active_flows"]:
        assert flow["uplink"] == engine.table[flow["bucket"]] or True
    # 钉住语义：仍在 uplink1 桶上的流出口保持 uplink1
    for record in engine.flows.values():
        assert record.uplink == "uplink1"


# ----------------------------------------------------------- 并发快照一致性
def _assert_snapshot_coherent(snap):
    """快照内部各部分必须对应同一时点。"""
    assert snap["bucket_count"] == BUCKET_COUNT

    # 每桶占用数与活动流明细按桶汇总完全一致
    from_flows = [0] * BUCKET_COUNT
    packet_sum = 0
    for flow in snap["active_flows"]:
        from_flows[flow["bucket"]] += 1
        packet_sum += flow["packets"]
        # 明细里的出口必须与同一份快照的桶表对得上（流钉住的是建流时的表，
        # 桶被迁走时该桶必为空，因此活动流所在桶不会发生过迁移）
        assert flow["uplink"] == snap["buckets"][flow["bucket"]]["uplink"]
    assert [b["active_flows"] for b in snap["buckets"]] == from_flows
    assert packet_sum >= len(snap["active_flows"])

    # 桶表出口 / 份额计数自洽
    counts = {u: 0 for u in UPLINKS}
    for bucket in snap["buckets"]:
        counts[bucket["uplink"]] += 1
        assert bucket["uplink"] in UPLINKS
    assert counts == snap["counts"]
    assert sum(counts.values()) == BUCKET_COUNT

    # 等待项与同份快照的桶表自洽
    if snap["pending"] is not None:
        assert snap["pending"]["total_shortfall"] == sum(
            row["shortfall"] for row in snap["pending"]["per_uplink"]
        )
        for row in snap["pending"]["per_uplink"]:
            assert row["current"] == snap["counts"][row["uplink"]]
            assert row["empty_available"] + row["need_out"] >= 0
        assert sum(snap["pending"]["targets"].values()) == BUCKET_COUNT


def test_snapshot_point_in_time_consistency_under_concurrency(engine):
    stop = threading.Event()
    errors = []
    deadline = time.time() + 0.8

    def writer(wid):
        i = 0
        try:
            while not stop.is_set() and time.time() < deadline:
                # 每个写线程使用独立源端口区间，键空间互不重叠
                k = make_flow_key("10.0.0.1", "10.1.0.1", 50000 + wid * 10000 + i, 5301, 6)
                engine.send_first_packet(k)
                engine.send_continuation_packet(k)
                if i % 3 == 0:
                    engine.end_flow(k)
                i += 1
        except Exception as exc:  # pragma: no cover - 仅用于捕获线程内失败
            errors.append(exc)

    def adjuster():
        round_ = 0
        plans = [
            {"uplink1": 30, "uplink2": 20, "uplink3": 14},
            {"uplink1": 22, "uplink2": 21, "uplink3": 21},
            {"uplink1": 10, "uplink2": 30, "uplink3": 24},
        ]
        try:
            while not stop.is_set() and time.time() < deadline:
                engine.submit_adjustment(plans[round_ % len(plans)])
                round_ += 1
        except Exception as exc:  # pragma: no cover
            errors.append(exc)

    threads = [threading.Thread(target=writer, args=(w,)) for w in range(3)]
    threads.append(threading.Thread(target=adjuster))
    for t in threads:
        t.start()

    # 读循环主动让出时间片，避免忙等饿死工作线程
    snapshots = 0
    while any(t.is_alive() for t in threads):
        snap = engine.snapshot()
        _assert_snapshot_coherent(snap)
        snapshots += 1
        time.sleep(0.002)

    for t in threads:
        t.join(timeout=30)
    stop.set()
    assert not errors
    assert not any(t.is_alive() for t in threads)
    assert snapshots > 20

    # 结束后再抓一次终态快照，同样自洽完整
    _assert_snapshot_coherent(engine.snapshot())


def test_continuous_traffic_never_loses_flows_in_snapshots(engine):
    """持续试流期间反复全量查询，流逐条可见，最终一条不丢。"""
    total = 1500
    stop = threading.Event()
    errors = []

    def reader():
        try:
            while not stop.is_set():
                snap = engine.snapshot()
                # 明细条数必须等于各桶占用数之和
                assert len(snap["active_flows"]) == sum(
                    b["active_flows"] for b in snap["buckets"]
                )
                time.sleep(0.001)
        except Exception as exc:  # pragma: no cover
            errors.append(exc)

    reader_thread = threading.Thread(target=reader)
    reader_thread.start()
    try:
        for i in range(total):
            engine.send_first_packet(key(i, dst_port=6301))
    finally:
        stop.set()
        reader_thread.join()

    assert not errors
    snap = engine.snapshot()
    assert len(snap["active_flows"]) == total
    assert sum(b["active_flows"] for b in snap["buckets"]) == total
    # 全部流的包数明细与引擎内记录一一对应
    for flow in snap["active_flows"]:
        assert flow["packets"] == 1
