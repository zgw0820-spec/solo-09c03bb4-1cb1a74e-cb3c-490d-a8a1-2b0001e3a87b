from fastapi.testclient import TestClient

from app.main import app
from app.engine import hash_bucket

client = TestClient(app)


def tuple_payload(i, dst_port=443):
    return {
        "src_ip": "10.0.0.1",
        "dst_ip": "10.1.0.1",
        "src_port": 30000 + i,
        "dst_port": dst_port,
        "protocol": 6,
    }


def test_state_and_uplinks():
    resp = client.get("/api/state")
    assert resp.status_code == 200
    data = resp.json()
    assert data["bucket_count"] == 64
    assert len(data["buckets"]) == 64
    assert data["counts"] == {"uplink1": 22, "uplink2": 21, "uplink3": 21}
    assert data["pending"] is None

    resp = client.get("/api/uplinks")
    assert resp.json()["bucket_count"] == 64


def test_full_flow_lifecycle_and_pinned_uplink():
    payload = tuple_payload(1)
    r1 = client.post("/api/flows/first-packet", json=payload)
    assert r1.status_code == 200
    flow = r1.json()["flow"]
    bucket = flow["bucket"]
    uplink = flow["uplink"]

    r2 = client.post("/api/flows/continuation-packet", json=payload)
    assert r2.status_code == 200
    assert r2.json()["flow"]["bucket"] == bucket
    assert r2.json()["flow"]["uplink"] == uplink
    assert r2.json()["flow"]["packets"] == 2

    r3 = client.post("/api/flows/continuation-packet", json=tuple_payload(777))
    assert r3.status_code == 404

    r4 = client.post("/api/flows/end", json=payload)
    assert r4.status_code == 200
    assert r4.json()["ended_flow"]["bucket"] == bucket

    r5 = client.post("/api/flows/end", json=payload)
    assert r5.status_code == 404


def test_invalid_five_tuple_rejected():
    bad = tuple_payload(1)
    bad["dst_ip"] = "not-an-ip"
    assert client.post("/api/flows/first-packet", json=bad).status_code == 422
    bad2 = tuple_payload(1)
    bad2["src_port"] = 70000
    assert client.post("/api/flows/first-packet", json=bad2).status_code == 422


def test_adjustment_validation_and_feasible_switch():
    bad_sum = {"uplink1": 30, "uplink2": 20, "uplink3": 13}
    r = client.post("/api/adjustments", json=bad_sum)
    assert r.status_code == 422
    assert "64" in r.json()["detail"]

    neg = {"uplink1": -1, "uplink2": 32, "uplink3": 33}
    assert client.post("/api/adjustments", json=neg).status_code == 422

    r = client.post("/api/adjustments", json={"uplink1": 30, "uplink2": 20, "uplink3": 14})
    assert r.status_code == 200
    assert r.json()["applied"] is True
    assert client.get("/api/state").json()["counts"] == {
        "uplink1": 30,
        "uplink2": 20,
        "uplink3": 14,
    }


def test_dry_run_is_preview_only():
    before = client.get("/api/state").json()["counts"]
    r = client.post(
        "/api/adjustments/dry-run",
        json={"uplink1": 20, "uplink2": 22, "uplink3": 22},
    )
    assert r.status_code == 200
    assert r.json()["feasible"] is True
    assert client.get("/api/state").json()["counts"] == before


def _occupy_u1_buckets(n):
    state = client.get("/api/state").json()
    u1 = {b["index"] for b in state["buckets"] if b["uplink"] == "uplink1"}
    found = {}
    i = 0
    while len(found) < n:
        p = tuple_payload(i, dst_port=8443)
        b = hash_bucket((p["src_ip"], p["dst_ip"], p["src_port"], p["dst_port"], p["protocol"]))
        if b in u1 and b not in found:
            resp = client.post("/api/flows/first-packet", json=p)
            assert resp.status_code == 200
            found[b] = p
        i += 1
    return found


def test_wait_then_auto_switch_integration():
    # 先恢复到初始份额，避免用例间状态污染
    client.post("/api/adjustments", json={"uplink1": 22, "uplink2": 21, "uplink3": 21})

    flows = _occupy_u1_buckets(22)
    r = client.post(
        "/api/adjustments", json={"uplink1": 10, "uplink2": 30, "uplink3": 24}
    )
    assert r.status_code == 200
    assert r.json()["applied"] is False
    pending = client.get("/api/state").json()["pending"]
    assert pending["total_shortfall"] == 12

    # 等待期间新流仍按现行表
    state = client.get("/api/state").json()
    u2_buckets = {b["index"] for b in state["buckets"] if b["uplink"] == "uplink2"}
    i = 5000
    while True:
        p = tuple_payload(i, dst_port=9443)
        b = hash_bucket((p["src_ip"], p["dst_ip"], p["src_port"], p["dst_port"], p["protocol"]))
        if b in u2_buckets:
            resp = client.post("/api/flows/first-packet", json=p)
            assert resp.json()["flow"]["uplink"] == "uplink2"
            client.post("/api/flows/end", json=p)
            break
        i += 1

    # 释放 12 个 uplink1 桶，最后一次结束触发自动切表
    for idx, bucket in enumerate(sorted(flows)[:12], start=1):
        resp = client.post("/api/flows/end", json=flows[bucket])
        result = resp.json()["retry_result"]
        if idx < 12:
            assert result["applied"] is False
        else:
            assert result["applied"] is True

    state = client.get("/api/state").json()
    assert state["pending"] is None
    assert state["counts"] == {"uplink1": 10, "uplink2": 30, "uplink3": 24}

    # 新有效目标替换：恢复初始份额（当前占用下 uplink1 桶仍有 10 条流，该目标无需 u1 让出）
    r = client.post(
        "/api/adjustments", json={"uplink1": 22, "uplink2": 21, "uplink3": 21}
    )
    assert r.json()["applied"] is True
    assert r.json()["replaced_pending"] is False
