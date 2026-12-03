# 网关路由指标台（Flask + Prometheus）

面向网关告警场景的最小可用服务：**全站请求数 / 5xx 数**作为告警主指标长期累计；
**路由明细名单（最多 20 条路径）**只在排障时临时维护。Flask 同时提供：

- `GET /metrics`：Prometheus 文本格式指标出口（每次抓取一份时点一致的快照）；
- 网页仪表盘：批量上报路径+状态码、整份换名单、发起/暂停一次**真实的** `/metrics` 抓取；
- JSON API：供脚本 / 压测 / 外部系统调用；
- `docker compose up --build` 一键启动。

## 1. 核心语义（与需求逐条对应）

1. **全站总计**：每笔上报事件都使 `gateway_site_requests_total` +1；状态码在 `500..599`
   时 `gateway_site_5xx_total` +1。全站指标与名单无关、永不重置。
2. **每批按同一份名单入账**：一批事件在一次加锁内应用，应用时读取当前名单一次，
   因此整批事件使用同一份名单代次。API 响应会回显该批使用的 `roster_generation`
   以及每个桶的增量归因。
3. **明细归属**：事件路径在当前名单中 → 计入该路径的序列；不在名单中 → 计入永久的
   `route="__other__",route_seq="0"` 桶。
4. **换名单的累加规则**（`POST /api/roster` 整份替换）：
   - 仍在名单内的路径**复用原 `route_seq`**，计数接着累加；
   - 新加入的路径分配**单调递增的新 `route_seq`**，计数从 0 开始；
   - 路径移出后再加入，同样分配**可区分的新序列**（旧序列保留在 `/api/state`
     的 `ledger.series` 历史中，`/metrics` 只导出当前名单 + `__other__`）；
   - 全站总计与 `__other__` 不受换表影响。
5. **超限 / 非法整份拒绝**：名单超过 20 条、含重复路径、空串或非字符串时返回
   `400 {"rejected":true,...,"current":{...原名单...}}`，旧名单与所有计数不变。
   上报批次同样先全量校验再入账，非法批次不会部分写入。
6. **抓取时点一致性**：`/metrics` 处理时在锁内复制出一个 `Snapshot`（名单顺序、
   各序列计数、全站/其他计数、时间戳），整份文档只由该快照渲染；响应头带
   `X-Snapshot-Id` / `X-Roster-Generation` / `X-Snapshot-Time`。网页发起的抓取
   是后端用 `urllib` 对本服务 `/metrics` 的**真实 HTTP GET**，并只解析这一份响应体，
   不与第二次 API 读拼接。抓取循环运行期间上报、换名单均正常；每份抓取各自是一个
   一致快照。后台抓取可**发起 / 暂停 / 继续**，也可“立即抓取一次”。
7. **乱序安全（回退防护）**：手动抓取与后台循环可能并发，HTTP 响应到达顺序不等于
   `/metrics` 的真实取样顺序。后端按 `X-Snapshot-Id`（`snap-<n>`，账本的单调快照号）
   判定新旧，只有取样号更新的**成功**快照才能成为 `latest_success`；迟到的旧快照响应
   仍按编号记入历史，但绝不会把“最新成功快照”刷回旧名单。**抓取失败**（连接拒绝、
   超时、HTTP 5xx 等）只记为一次失败尝试并暴露原因，不覆盖最近一次成功快照。网页轮询
   另带单调 poll-token 与快照号双重防护，乱序到达的旧轮询响应会被丢弃，最新栏只进不退。

## 2. 目录结构

```
.
├── app.py              # Flask 应用与全部 HTTP 路由（gunicorn 目标 app:app）
├── store.py            # 线程安全账本：批次入账、名单换表、序列分配、快照
├── metrics_render.py   # 由单个 Snapshot 渲染 Prometheus 文本（含标签转义）
├── scrape.py           # 真实 /metrics 抓取控制器：一次性 / 后台循环 / 暂停 / 解析
├── templates/index.html
├── static/style.css    # 仪表盘样式（无外部 CDN 依赖）
├── static/app.js       # 仪表盘交互（原生 JS，含乱序轮询防护与失败横幅）
├── tests/selfcheck.py  # 90 项断言的端到端自测（真实 HTTP，标准库为主）
├── tests/scrape_rollback_e2e.py  # 抓取回退修复的端到端回归（乱序/失败/并发）
├── requirements.txt    # Flask / prometheus-client（抓取解析用）/ gunicorn
├── Dockerfile
├── docker-compose.yml
└── .dockerignore
```

## 3. 用 Docker Compose 启动

```bash
docker compose up --build
# 服务：http://localhost:8000
# 仪表盘：http://localhost:8000/
# 指标：  http://localhost:8000/metrics
# 健康：  http://localhost:8000/api/health
```

容器内以 **gunicorn 单 worker + gthread 8 线程**运行（`Dockerfile` 的 CMD）。
单 worker 是刻意的：账本与抓取线程都在进程内存中，多 worker 会各自持有一份账本。
`SCRAPE_BASE_URL` 在 compose 中设为 `http://127.0.0.1:8000`，容器内抓取走回环。

> 本开发沙箱没有 docker CLI / daemon，且禁止 unprivileged user namespace，
> 因此未能在此环境实际执行 `docker compose up`；等价的生产启动命令
> （`gunicorn --workers 1 --worker-class gthread --threads 8 app:app`）已在本机
> 用 requirements.txt 中锁定的同版本依赖实测通过，详见第 7 节。

## 4. 本地直接运行（不用 Docker）

```bash
python3 -m pip install -r requirements.txt
PORT=8000 python3 app.py          # Flask 开发服务器，threaded=True
```

## 5. HTTP API

所有写接口接收 `Content-Type: application/json`。

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/` | 网页仪表盘 |
| GET | `/metrics` | Prometheus 指标出口（快照一致，响应含 `X-Snapshot-*` 头） |
| GET | `/api/health` | 健康检查 |
| GET | `/api/state` | 完整状态：全站、`__other__`、当前名单（含 seq/计数）、全部历史序列、批次/事件数 |
| POST | `/api/report` | 批量上报。body：`{"events":[{"path":"/a","status":200}, ...]}`，也接受裸数组或单对象；单批最多 10000 笔 |
| POST | `/api/roster` | 整份换名单。body：`{"paths":["/a","/b"]}` 或裸数组；最多 20 条，重复/非法整份 400 拒绝 |
| GET | `/api/scrape/status` | 抓取状态（idle/running/paused）、间隔、`latest_success`（按真实取样序的最新成功快照）、`latest_attempt`（含失败原因的最近一次尝试）、`latest`（= `latest_success` 的兼容别名）、最近 30 份摘要（含 `snapshot_seq`） |
| POST | `/api/scrape/start` | 发起后台循环抓取，可带 `{"interval": 0.5}`（0.2–300 秒）；paused 时调用即继续 |
| POST | `/api/scrape/pause` | 暂停后台抓取（最近一份成功快照保留） |
| POST | `/api/scrape/resume` | 继续（等价于不带 interval 的 start） |
| POST | `/api/scrape/once` | 同步执行一次**真实** `/metrics` HTTP 抓取并返回本次结果（成功含解析与原始文本；失败返回 200 信封内 `result.ok=false` 与原因，不覆盖最新成功快照） |
| GET | `/api/scrape/results` | 最近抓取摘要列表（按编号倒序，成功与失败都在） |
| GET | `/api/scrape/results/<id>` | 某份抓取的完整记录（含原始指标文本；失败记录含错误原因），超窗/不存在返回 404 |

### 示例

```bash
# 1) 换一份两条路径的名单
curl -sS -X POST http://localhost:8000/api/roster \
  -H 'Content-Type: application/json' \
  -d '{"paths":["/api/orders","/api/pay"]}'

# 2) 批量上报（同一批共用 gen 1 的名单）
curl -sS -X POST http://localhost:8000/api/report \
  -H 'Content-Type: application/json' \
  -d '{"events":[
    {"path":"/api/orders","status":200},
    {"path":"/api/orders","status":500},
    {"path":"/api/pay","status":503},
    {"path":"/api/unknown","status":404}
  ]}'

# 3) 超限换表（21 条）-> 400，原名单不变
python3 - <<'PY'
import json, urllib.request
body = json.dumps({"paths":[f"/p{i}" for i in range(21)]}).encode()
req = urllib.request.Request("http://localhost:8000/api/roster", data=body,
                             headers={"Content-Type":"application/json"}, method="POST")
try:
    urllib.request.urlopen(req)
except urllib.error.HTTPError as e:
    print(e.code, json.loads(e.read())["error"])
PY

# 4) 发起 / 暂停真实抓取
curl -sS -X POST http://localhost:8000/api/scrape/start -H 'Content-Type: application/json' -d '{"interval":1}'
curl -sS -X POST http://localhost:8000/api/scrape/pause
curl -sS -X POST http://localhost:8000/api/scrape/once
```

## 6. Prometheus 指标与告警

```text
# 以下为第 5 节示例（名单 ["/api/orders","/api/pay"] + 4 笔事件）的真实输出
# HELP gateway_site_requests_total 全站累计请求数
# TYPE gateway_site_requests_total counter
gateway_site_requests_total 4
# HELP gateway_site_5xx_total 全站累计 5xx
# TYPE gateway_site_5xx_total counter
gateway_site_5xx_total 2
# HELP gateway_route_requests_total 明细路径请求数（含 __other__）
# TYPE gateway_route_requests_total counter
gateway_route_requests_total{route="/api/orders",route_seq="1"} 2
gateway_route_requests_total{route="/api/pay",route_seq="2"} 1
gateway_route_requests_total{route="__other__",route_seq="0"} 1
# HELP gateway_route_5xx_total ...
gateway_route_5xx_total{route="/api/orders",route_seq="1"} 1
gateway_route_5xx_total{route="/api/pay",route_seq="2"} 1
gateway_route_5xx_total{route="__other__",route_seq="0"} 0
# 辅助 gauge：gateway_roster_size 2 / gateway_roster_generation 1 /
#           gateway_snapshot_timestamp_seconds 1796290618.268
```

建议告警（与“靠全站请求数和 5xx 数”的定位一致）：

```promql
# 全站请求速率（确认流量在）
sum(rate(gateway_site_requests_total[5m]))

# 全站 5xx 速率
sum(rate(gateway_site_5xx_total[5m]))

# 5xx 错误率 > 5% 持续 5 分钟
sum(rate(gateway_site_5xx_total[5m]))
  / sum(rate(gateway_site_requests_total[5m])) > 0.05
```

排障时把关注路径提交进名单，即可在 `gateway_route_*` 中按 `route` / `route_seq`
查看明细；若某路径经历过“移出再加入”，用 `route_seq` 区分新旧序列，避免计数器
重置/合并造成的速率抖动。

## 7. 自测与实测结果

自测脚本 `tests/selfcheck.py` 对**正在运行的真实服务**发 HTTP 请求（含真实抓取、
并发压测），覆盖：健康与页面、两阶段批次归因、换名单的延续/新序列/旧序列留存、
清空与重新加入的 seq 区分、21 条超限与重复/非法整份拒绝、非法批次原子性、
`/metrics` 文本与标签、快照响应头与正文代次一致、`scrape/once`、后台 start/pause
（暂停后不再产生新抓取）、4 秒三线程并发（上报 + 换名单 + 高频抓 `/metrics`）
下零 API 错误且每份文档头/正文代次一致。

本次交付前在本沙箱实测（修复回归专项）：

| 验证项 | 命令 / 方式 | 结果 |
| --- | --- | --- |
| Python 语法 | `python3 -m py_compile app.py store.py metrics_render.py scrape.py tests/selfcheck.py tests/scrape_rollback_e2e.py` | 通过 |
| 前端语法 / ID 对账 | `node --check static/app.js`；脚本引用的 39 个元素 ID 与 HTML 全部对得上 | 通过 |
| 依赖干净安装（等同 Dockerfile 的 `pip install -r requirements.txt`） | 全新 target 目录安装锁定版本 | Flask 3.1.3 / prometheus-client 0.26.0 / gunicorn 23.0.0 安装成功 |
| 回退修复单元/集成（可控 stub 目标：慢旧快照 vs 快新快照、HTTP500/拒连失败、编号历史、30 条留窗、状态字段、Flask 全栈） | `python3 /tmp/fixtest/test_scrape_fix.py` | **38 passed, 0 failed** |
| 回退修复端到端（活服务：换名单+真实自抓取、乱序轮询客户端守卫、慢旧快照不回退、失败保留好快照、上报/换名单并发、历史按编号详情） | `python3 tests/scrape_rollback_e2e.py --base-url <live>` | **30 passed, 0 failed**（Flask 开发服务器与 gunicorn 各跑一遍） |
| 原 90 项端到端断言（Flask 开发服务器 `python app.py`） | `python3 tests/selfcheck.py` | **90 passed, 0 failed，ALL CHECKS PASSED** |
| 原 90 项端到端断言（Dockerfile 等价生产命令：gunicorn `--workers 1 --worker-class gthread --threads 8`） | 同脚本打 gunicorn 端口 | **90 passed, 0 failed**（嵌套自抓取在 gthread 下无死锁） |
| 前端乱序/失败回归（jsdom 24 加载真实 `index.html` + `app.js`，mock fetch） | `node dom_check.mjs` / `node poll_guard.mjs` | **15/15 + 4/4 通过，0 页面脚本错误**：乱序轮询旧响应被丢弃、慢后台旧快照不回退、失败横幅显示原因且好快照保留、历史失败详情、返回最新快照强制重绘 |
| 运维并发场景（后台 0.3s 循环 + 手动抓取 + 换名单 + 上报，5s，单浏览器串行轮询） | `python3 /tmp/fixtest/operator_scenario.py` | 两种服务器均 **0 回退、0 API 错误**，暂停后最新成功快照正确 |
| Compose YAML | js-yaml 解析 `docker-compose.yml` | 合法，服务/端口 8000/环境变量/健康检查结构正确 |
| 服务日志 | 自测期间扫描 gunicorn / Flask 日志 | 无 traceback、无 500（预期的 400 拒绝均为测试断言） |

复现：

```bash
# 终端 A
docker compose up --build        # 或：pip install -r requirements.txt && python3 app.py
# 终端 B
python3 tests/selfcheck.py --base-url http://127.0.0.1:8000
python3 tests/scrape_rollback_e2e.py --base-url http://127.0.0.1:8000
```

## 8. 已知限制 / 未完成项

- **未在本机执行 Docker Compose**：沙箱无 docker/podman/containerd 二进制与
  daemon，且 `unshare -Urn` 被拒（无法 rootless 容器）。Dockerfile 与
  compose 文件已按规范编写并做 YAML/命令等价验证，镜像构建与 `compose up`
  需在有 Docker 的环境（或评审环境）中执行；应用本身已用与镜像内相同的
  Python 3.11、锁定依赖和 gunicorn 启动参数实测通过。
- 状态为**进程内存态**：容器重启 / 多 worker 会丢失或分裂账本（已用单 worker
  规避）。任务未要求持久化；如需跨重启保留，可后续加 SQLite/Redis 快照。
- 无鉴权与 TLS：定位为内网网关排障小工具，compose 直接暴露 8000 端口；
  生产使用应放到反向代理 / 内网或加认证。
- 明细导出只含**当前名单（≤20）+ `__other__`**；历史序列（含已移出路径的旧 seq）
  可通过 `GET /api/state` 的 `ledger.series` 查看，抓取记录保留最近 30 份。
- 后台抓取间隔下限 0.2s、记录保留 30 份、单批上限 10000 笔、请求体上限 8 MiB，
  均为演示量级的保护值。
