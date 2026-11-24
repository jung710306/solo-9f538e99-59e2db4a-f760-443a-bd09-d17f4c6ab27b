# 灰度放量核查 API（FastAPI + Prometheus 直方图）

灰度发布后，值班员需要确认最近的请求里是否**至少 99% 在延迟限时内完成**。
本服务周期性抓取两个本地样例目标暴露的 Prometheus 延迟直方图，按桶计数增量
算出两实例合计达标比例的**上下界**，并给出放量建议。

## 判定规则

每实例取**最近两次抓取**，且必须同时满足：

1. 两次抓取都在近 **3 秒**新鲜窗口内；
2. 两次抓取来自**同一进程**（`run_id` / 进程启动时间一致，重启会被识别）；
3. 两次抓取间隔**至少 1 秒**。

满足后用两次抓取的**累计桶计数之差**得到窗口内各桶的增量，再按给定延迟阈值
`threshold` 计算达标请求数的上下界：

- 下界：确定落在 `<= threshold` 桶内的请求数；
- 上界：可能落在 `<= threshold` 内的请求数；
- 当阈值恰好等于桶边界时答案确定（上下界相等）；当阈值落在某个桶内部时，
  该桶内的请求无法逐个判断，**保留不确定范围**。

两实例桶边界不同也没关系：各自算出上下界后再相加。

| 条件 | 决策 |
| --- | --- |
| 达标比例**下界 ≥ 99%** | `proceed` 可以放量 |
| 达标比例**上界 < 99%** | `halt` 停止放量 |
| 区间跨越 99%，或两实例窗口合计**零流量** | `inconclusive` 证据不足 |
| 等待样本超时 | `inconclusive`，并在 `missing_instances` 中点名缺证据的实例及原因 |

## 接口

打开 `http://localhost:8000/docs` 可直接在 Swagger UI 填参调用。

### `GET /check`

查询参数：

| 参数 | 含义 |
| --- | --- |
| `threshold` | 延迟阈值（秒，> 0），超过视为不达标 |
| `max-wait` | 最长等待样本时间（秒，0 < x ≤ 60），超时即按缺证据返回 |
| `target` | 可选，达标比例目标，默认 `0.99` |

样本齐了立即返回；缺样本时等待到 `max-wait`。每个请求独立计时，
一个请求超时不会影响其他并发核查；所有并发核查共用同一套抓取样本。

### `GET /stats`

返回每个实例的实际抓取次数（成功/失败）、最近抓取时刻、当前进程 id，
以及当前被选为样本的两次抓取时刻、间隔与窗口请求数。

### `GET /health`

存活探针。

### `GET /slowest`（慢请求演练排名）

延迟告警后，值班员按 **UTC 整秒**窗口查询最近 10 分钟内最慢的演练请求。
窗口为半开区间 **`[start, end)`（含起点、不含终点）**，按请求的**开始时刻**
判定是否入窗。

查询参数：

| 参数 | 含义 |
| --- | --- |
| `start` | 窗口起点（UTC 整秒 Unix 时间戳，含起点），不得早于当前时刻 10 分钟 |
| `end` | 窗口终点（UTC 整秒 Unix 时间戳，不含终点），不得落在未来 |
| `detail_budget` | 每实例最多逐秒读取明细的秒数，默认且上限 60；其余秒只用汇总回答 |

返回 `slowest` 中最慢的 **10 条**已完成请求，每条含实例名、请求号、开始时刻、
实测耗时；排序为耗时降序，**耗时相同时按实例名、请求号升序**。

出现下列情况时不排名（`ranked=false`），并在 `blocked_instances` 中点名样例与原因：

- 该样例在窗口内仍有请求**未结束**（在途请求，给出请求号）；
- 该样例在窗口内**发生重启**，该段记录缺失。

窗口超过 60 秒逐秒预算时，超出部分由事先维护的**每秒汇总**回答；若汇总显示
这些秒仍可能有更慢请求、前 10 名可能不完整，会在 `summary_only_note` 中说明，
建议缩小时间范围重试。

## 样例目标的控制接口

两个样例目标（`sample-a`、`sample-b`）桶边界不同：

- A：`0.05, 0.1, 0.25, 0.5, 1, 2.5, 5`
- B：`0.1, 0.3, 0.7, 1.5, 3, 6`

| 接口 | 作用 |
| --- | --- |
| `POST /drill` | body `{"wait_seconds": 1.5}`，发起一次演练：分配本进程请求号、等待指定秒数，把**实测耗时**计入直方图与演练账本 |
| `GET /requests` | 按 `start`/`end`（UTC 整秒、`[start,end)`）返回每秒汇总，以及最多 60 秒的逐请求明细 |
| `POST /inject` | body `{"duration_seconds": 0.23, "count": 1}`，直接注入请求耗时 |
| `POST /restart` | 模拟进程重启：新 `run_id`、新启动时间、计数清零 |
| `GET /state` | 查看内存中的桶计数、进程信息与演练累计统计 |
| `GET /metrics` | Prometheus 文本格式直方图 |

### 演练请求的记账规则

- **请求号**在请求开始时按进程内自增分配；进程重启后从 1 重新计数。
- 演练结束时用单调钟测量**真实耗时**（睡眠可能有抖动），并写入原 Prometheus
  直方图的对应桶、`_count` 与 `_sum`。
- 每台实例**每个开始秒最多保留 10 条**已完成请求明细，超限时保留最慢的 10 条
  （耗时相同保留请求号更小者）；每秒的完成数、最小/最大耗时汇总始终保留全部。
- 重启会轮换 `run_id` 但保留演练历史与重启时刻。**重启前开始、重启后才完成的
  请求会被丢弃**（响应 `counted=false`），既不计入新进程直方图，也不进入排名；
  覆盖重启时刻的窗口一律暂缓排名。
- 明细按"最慢秒优先"选择，逐秒读取严格限制在每实例 60 秒以内，其余秒由汇总回答。

## 用 docker compose 启动

```bash
docker compose up --build
# verifier  http://localhost:8000/docs
# sample-a  http://localhost:9101/metrics
# sample-b  http://localhost:9102/metrics
```

试跑示例：

```bash
# 每实例注入 99 个 0.2s + 1 个 2s 请求
curl -X POST localhost:9101/inject -H 'content-type: application/json' \
  -d '{"duration_seconds":0.2,"count":99}'
curl -X POST localhost:9101/inject -H 'content-type: application/json' \
  -d '{"duration_seconds":2.0,"count":1}'
curl -X POST localhost:9102/inject -H 'content-type: application/json' \
  -d '{"duration_seconds":0.2,"count":99}'
curl -X POST localhost:9102/inject -H 'content-type: application/json' \
  -d '{"duration_seconds":2.0,"count":1}'

# 等 ~2 秒让下一个抓取窗口覆盖注入流量，然后核查
curl 'localhost:8000/check?threshold=0.5&max-wait=8'
# 模拟进程重启
curl -X POST localhost:9101/restart

# 发起可设等待秒数的演练（返回请求号与实测耗时，自动计入直方图）
curl -X POST localhost:9101/drill -H 'content-type: application/json' \
  -d '{"wait_seconds":1.5}'

# 按 UTC 整秒查询最近 10 分钟内 [start,end) 的最慢 10 条
END=$(date -u +%s); START=$((END-300)); END=$((END+1))
curl "localhost:8000/slowest?start=$START&end=$END"
```

> 注意：核查只看“最近两次抓取之间”的增量，因此注入后要等下一次抓取
> （抓取间隔约 1.05s），流量才会出现在样本窗口里；再下一次抓取后窗口即滑过。

## 不用 Docker 的本地启动

```bash
pip install -r requirements.txt
./run_local.sh
```

## 测试

```bash
pip install -r requirements-dev.txt
pytest -q
```

- `tests/test_histogram.py`：解析、桶增量、上下界、双实例不同桶布局的纯函数测试；
- `tests/test_scraper_selection.py`：新鲜窗口、1 秒间隔、跨进程/计数器回滚的样本选择；
- `tests/test_drill_store.py`：演练账本的请求号、每秒 10 条裁剪与平局规则、重启丢弃、明细预算、保留期；
- `tests/test_ranking.py`：UTC 窗口校验、在途/重启闸门、最慢 10 合并与平局排序、汇总完整性；
- `tests/test_integration.py`：真实 uvicorn 进程的端到端测试，覆盖
  proceed / halt / 不确定区间 / 零流量 / 重启恢复 / 缺实例超时 / 并发共享样本 / 统计；
- `tests/test_drill_integration.py`：演练计入直方图、最慢排名与平局、在途暂缓、
  跨窗完成、单台重启丢弃与暂缓、每秒上限、60 秒预算、窗口校验与 `/docs`。

## 配置（环境变量）

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `SCRAPE_TARGETS` | `sample-a=http://sample-a:9101/metrics,sample-b=...` | 抓取实例，`名称=URL` 逗号分隔 |
| `SAMPLE_BUCKETS` | A/B 各自默认 | 样例目标的桶边界，逗号分隔 |
| `INSTANCE_ID` | `sample-a` | 样例目标实例标识 |
