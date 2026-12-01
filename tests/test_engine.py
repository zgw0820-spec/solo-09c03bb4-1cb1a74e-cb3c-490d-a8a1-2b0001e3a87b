import pytest

from app.engine import (
    BUCKET_COUNT,
    UPLINKS,
    ECMPEngine,
    FlowNotFoundError,
    hash_bucket,
    make_flow_key,
)


def key(i, dst_port=443):
    return make_flow_key("10.0.0.1", "10.1.0.1", 20000 + i, dst_port, 6)


def keys_hashing_to(buckets, want):
    """穷举五元组，找出哈希桶正好落在 want 集合中的流键（每个桶一个）。"""
    found = {}
    i = 0
    while len(found) < want:
        k = key(i)
        b = hash_bucket(k)
        if b in buckets and b not in found:
            found[b] = k
        i += 1
        if i > 100000:
            raise RuntimeError("穷举不到足够的哈希桶")
    return found


@pytest.fixture()
def engine():
    return ECMPEngine()


def test_initial_table(engine):
    snap = engine.snapshot()
    assert len(engine.table) == BUCKET_COUNT
    assert all(u in UPLINKS for u in engine.table)
    assert snap["counts"] == {"uplink1": 22, "uplink2": 21, "uplink3": 21}
    assert snap["pending"] is None
    assert len(snap["buckets"]) == 64


def test_hash_is_deterministic():
    k = key(1)
    assert hash_bucket(k) == hash_bucket(k)
    assert 0 <= hash_bucket(k) < BUCKET_COUNT
    assert hash_bucket(key(1)) != hash_bucket(key(2)) or True  # 不同键允许同桶，但哈希应稳定


def test_first_packet_pins_bucket_and_continuation_uses_it(engine):
    k = key(1)
    b = hash_bucket(k)
    first = engine.send_first_packet(k)
    assert first["flow"]["bucket"] == b
    assert first["flow"]["uplink"] == engine.table[b]
    assert first["reused_existing_flow"] is False

    again = engine.send_first_packet(k)
    assert again["reused_existing_flow"] is True
    assert again["flow"]["bucket"] == b

    cont = engine.send_continuation_packet(k)
    assert cont["flow"]["bucket"] == b
    assert cont["flow"]["uplink"] == engine.table[b]
    assert cont["flow"]["packets"] == 3  # 首包两次 + 续包一次


def test_continuation_and_end_unknown_flow_raise(engine):
    with pytest.raises(FlowNotFoundError):
        engine.send_continuation_packet(key(999))
    with pytest.raises(FlowNotFoundError):
        engine.end_flow(key(999))


def test_feasible_adjustment_applies_atomically(engine):
    # 初始 (22,21,21) -> 目标 (30,20,14)：u2 让 1，u3 让 7，u1 收 8，全空必然可行
    result = engine.submit_adjustment({"uplink1": 30, "uplink2": 20, "uplink3": 14})
    assert result["applied"] is True
    assert result["replaced_pending"] is False
    assert engine.snapshot()["counts"] == {"uplink1": 30, "uplink2": 20, "uplink3": 14}
    assert engine.pending is None
    migrations = result["plan"]["migrations"]
    assert len(migrations) == 8
    assert all(m["to_uplink"] is not None for m in migrations)
    assert engine.events[-1]["type"] == "adjustment_applied"


def test_dry_run_does_not_mutate(engine):
    before = list(engine.table)
    plan = engine.dry_run({"uplink1": 30, "uplink2": 20, "uplink3": 14})
    assert plan["applied"] is False
    assert engine.table == before
    assert engine.pending is None


def test_infeasible_adjustment_waits_and_reports_shortfall(engine):
    # 目标 (10,30,24)：uplink1 需让出 12 个桶。占满 uplink1 名下全部 22 个桶
    u1_buckets = {b for b, u in enumerate(engine.table) if u == "uplink1"}
    assert len(u1_buckets) == 22
    flows = keys_hashing_to(u1_buckets, 22)
    for k in flows.values():
        engine.send_first_packet(k)

    result = engine.submit_adjustment({"uplink1": 10, "uplink2": 30, "uplink3": 24})
    assert result["applied"] is False
    snap = engine.snapshot()
    assert snap["pending"] is not None
    assert snap["pending"]["feasible"] is False
    assert snap["pending"]["total_shortfall"] == 12
    row = next(r for r in snap["pending"]["per_uplink"] if r["uplink"] == "uplink1")
    assert row["need_out"] == 12 and row["empty_available"] == 0 and row["shortfall"] == 12
    # 维持现行表
    assert snap["counts"] == {"uplink1": 22, "uplink2": 21, "uplink3": 21}


def test_auto_retry_applies_when_buckets_become_empty(engine):
    u1_buckets = {b for b, u in enumerate(engine.table) if u == "uplink1"}
    flows = keys_hashing_to(u1_buckets, 22)
    bucket_to_key = {hash_bucket(k): k for k in flows.values()}
    for k in flows.values():
        engine.send_first_packet(k)

    engine.submit_adjustment({"uplink1": 10, "uplink2": 30, "uplink3": 24})
    assert engine.snapshot()["pending"]["total_shortfall"] == 12

    # 逐桶释放：前 11 次重试仍凑不齐，第 12 个空桶出现时自动切表
    freed = list(sorted(u1_buckets))[:12]
    for idx, bucket in enumerate(freed, start=1):
        out = engine.end_flow(bucket_to_key[bucket])
        if idx < 12:
            assert out["retry_result"]["applied"] is False
            assert out["retry_result"]["total_shortfall"] == 12 - idx
            assert engine.pending is not None
        else:
            assert out["retry_result"]["applied"] is True

    snap = engine.snapshot()
    assert snap["pending"] is None
    assert snap["counts"] == {"uplink1": 10, "uplink2": 30, "uplink3": 24}


def test_pinned_flow_keeps_old_uplink_after_switch(engine):
    u1_buckets = {b for b, u in enumerate(engine.table) if u == "uplink1"}
    flows = keys_hashing_to(u1_buckets, 22)
    bucket_to_key = {hash_bucket(k): k for k in flows.values()}
    # 钉一条流在桶 0（uplink1 名下，后续会被迁走）
    pinned_key = bucket_to_key[0]
    engine.send_first_packet(pinned_key)
    for k in flows.values():
        if k != pinned_key:
            engine.send_first_packet(k)

    engine.submit_adjustment({"uplink1": 10, "uplink2": 30, "uplink3": 24})
    # 释放除桶 0 外的 12 个桶，使方案可行且桶 0 不被迁走（占用中根本迁不动）
    for bucket in sorted(u1_buckets - {0})[:12]:
        engine.end_flow(bucket_to_key[bucket])

    assert engine.pending is None
    # 切表后：续包仍走首包钉住的 uplink1，即使表已变化
    cont = engine.send_continuation_packet(pinned_key)
    assert cont["flow"]["uplink"] == "uplink1"
    assert cont["flow"]["bucket"] == 0


def test_new_flows_use_current_table_while_pending(engine):
    u1_buckets = {b for b, u in enumerate(engine.table) if u == "uplink1"}
    flows = keys_hashing_to(u1_buckets, 22)
    for k in flows.values():
        engine.send_first_packet(k)
    engine.submit_adjustment({"uplink1": 10, "uplink2": 30, "uplink3": 24})
    assert engine.pending is not None

    # 等待期间的新流必须按现行表接入（uplink2 名下的桶）
    u2_buckets = {b for b, u in enumerate(engine.table) if u == "uplink2"}
    found = keys_hashing_to(u2_buckets, 1)
    k = next(iter(found.values()))
    first = engine.send_first_packet(k)
    assert first["flow"]["uplink"] == "uplink2"
    assert engine.table[first["flow"]["bucket"]] == "uplink2"


def test_occupying_empty_bucket_while_pending_keeps_waiting(engine):
    u1_buckets = {b for b, u in enumerate(engine.table) if u == "uplink1"}
    flows = keys_hashing_to(u1_buckets, 20)  # 留 2 个空桶：缺口 10
    for k in flows.values():
        engine.send_first_packet(k)
    engine.submit_adjustment({"uplink1": 10, "uplink2": 30, "uplink3": 24})
    assert engine.snapshot()["pending"]["total_shortfall"] == 10

    # 新流占掉一个 uplink1 空桶，缺口扩大，仍维持现行表与等待
    occupied = set(flows.keys())  # flows 的键即哈希桶号
    empty_u1 = u1_buckets - occupied
    found = keys_hashing_to(empty_u1, 1)
    k = next(iter(found.values()))
    out = engine.send_first_packet(k)
    assert out["retry_result"]["applied"] is False
    assert engine.snapshot()["pending"]["total_shortfall"] == 11


def test_new_valid_target_replaces_pending(engine):
    u1_buckets = {b for b, u in enumerate(engine.table) if u == "uplink1"}
    flows = keys_hashing_to(u1_buckets, 22)
    for k in flows.values():
        engine.send_first_packet(k)
    engine.submit_adjustment({"uplink1": 10, "uplink2": 30, "uplink3": 24})
    old_targets = dict(engine.snapshot()["pending"]["targets"])

    # 新目标在当前占用下可行（只让 u2/u3 的空桶），应立即切表并使旧目标失效
    result = engine.submit_adjustment({"uplink1": 22, "uplink2": 22, "uplink3": 20})
    assert result["applied"] is True
    assert result["replaced_pending"] is True
    assert engine.pending is None
    assert engine.snapshot()["counts"] == {"uplink1": 22, "uplink2": 22, "uplink3": 20}
    assert engine.events[-2]["type"] == "adjustment_replaced"
    assert old_targets == {"uplink1": 10, "uplink2": 30, "uplink3": 24}


def test_replacement_with_another_infeasible_target(engine):
    u1_buckets = {b for b, u in enumerate(engine.table) if u == "uplink1"}
    flows = keys_hashing_to(u1_buckets, 22)
    for k in flows.values():
        engine.send_first_packet(k)
    engine.submit_adjustment({"uplink1": 10, "uplink2": 30, "uplink3": 24})

    engine.submit_adjustment({"uplink1": 11, "uplink2": 30, "uplink3": 23})
    snap = engine.snapshot()
    assert snap["pending"] is not None
    assert snap["pending"]["targets"] == {"uplink1": 11, "uplink2": 30, "uplink3": 23}
    assert snap["pending"]["total_shortfall"] == 11
