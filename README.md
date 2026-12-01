# ECMP 三上联调权演练页

机房交换机按 **IPv4 五元组哈希**把流分到 **64 个 ECMP 桶**，同桶共用一个上联出口。
本项目用 FastAPI 提供一个三上联（uplink1 / uplink2 / uplink3）调权演练页，支持网管
试发首包、续包、结束指定流，并在严格的空桶约束下调整各上联的桶份额。

## 业务规则（实现要点）

1. 五元组 `(src_ip, dst_ip, src_port, dst_port, protocol)` 经 SHA-256 哈希后对 64 取模定桶。
2. 一条流在**首包**时按**现行桶表**确定桶与上联并钉住；续包始终返回首包出口，切表不影响已有流。
3. 调权目标为三个非负整数，**合计必须等于 64**，否则接口 422 拒绝。
4. 只迁移**当前没有活动流的空桶**。
5. 必须**一次凑齐**三个上联的全部目标份额才原子切表；任一上联名下可迁出的空桶不足，
   则**维持现行表**，调整进入等待，并在页面与接口中给出每个上联
   “还差几个可迁出的桶”。
6. 等待空桶与试算新表期间，新流仍然按**现行表**接入。
7. 桶占用发生变化（流结束使桶变空、或新流占掉空桶）后，若存在等待中的调整则**自动重试**，
   凑齐即自动切表；仍凑不齐则继续等待并刷新缺口。
8. 新的有效目标会**替换**等待中的调整，旧目标立即失效。

## 目录结构

```
app/
  engine.py        # 纯 Python 引擎：哈希、流钉桶、试算、等待与自动重试切表（线程安全）
  main.py          # FastAPI 路由与入参校验
  static/index.html# 单页演练界面（2 秒轮询 /api/state）
tests/
  test_engine.py   # 引擎规则单测（10 个用例）
  test_api.py      # HTTP 集成测（6 个用例，含等待→自动切换全链路）
Dockerfile
docker-compose.yml
requirements.txt / requirements-dev.txt
```

## 用 Docker Compose 启动

```bash
docker compose up --build
# 打开 http://localhost:8000
```

容器带 healthcheck（`/api/uplinks`），状态随容器内存保存，重启即回到初始表
（uplink1=22、uplink2=21、uplink3=21，轮询分配）。

## 本地（无 Docker 时）开发运行

```bash
python3 -m pip install -r requirements-dev.txt
python3 -m uvicorn app.main:app --host 0.0.0.0 --port 8000
python3 -m pytest -q
```

## HTTP 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/api/state` | 当前桶表（每桶出口/活动流数）、活动流、等待中的调整与缺口、事件日志 |
| POST | `/api/flows/first-packet` | 试发首包，按现行表定桶定出口并钉住 |
| POST | `/api/flows/continuation-packet` | 试发续包，返回首包钉住的桶与出口（流不存在返回 404） |
| POST | `/api/flows/end` | 结束指定五元组的流；桶变空时自动重试等待中的切表 |
| POST | `/api/adjustments/dry-run` | 试算新表，不改状态，返回迁移方案或各上联缺口 |
| POST | `/api/adjustments` | 提交目标（合计须为 64）；可行即原子切表，否则进入等待 |
| GET | `/api/uplinks` | 上联清单与桶总数 |

## 页面说明

- **试流区**：输入五元组后试发首包/续包、结束该流，响应中直接显示命中的哈希桶与出口。
- **调权区**：填写三个目标桶数（实时显示合计是否为 64），可先试算再提交；
  不可行时展示每个上联“需迁出 / 名下空桶 / 还差几个 / 需迁入”。
- **等待区**：展示等待中的目标与当前缺口；新目标提交后旧等待项即被替换。
- **桶表区**：64 格颜色区分上联，白框表示桶上有活动流（不可迁移）。
- **活动流表 / 事件日志**：列出所有在跑流的桶与出口，以及建流、结束、切表等事件。
