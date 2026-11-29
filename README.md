# 磁盘余量告警演练台

调磁盘余量告警等待时长的演练页：运维可改 PromQL 与等待时长，并发发起采样，
按 **实例 + 挂载点** 查看 `正常 / 待触发 / 告警` 三种状态。

## 规则与状态机（实现约定）

1. 查询返回的挂载点视为**命中**，用采样时间（替身响应头 `X-Mock-Sample-Ts`，
   即请求到达替身的时刻）计算连续命中时长；未命中立即清零。
2. **保存规则不等查询回包**：`POST /api/rules` 只更新内存规则并落盘，立即返回。
3. **改表达式**：清空全部告警与计时，`expr_version` 递增；尚未接纳的旧版本
   在途查询结果回包时标记 `stale_version` 作废，不落状态。
4. **只改等待时长**：沿用累计计时，立刻按最近一次已接纳采样重新判定；
   判定发生在回包接纳时读取当前规则，因此**在途结果也按新时长判定**。
5. **乱序防护**：`sample_ts` 早于最近已接纳采样的回包直接丢弃（`stale_order`），
   较早采样不会覆盖较新采样。
6. **查询失败不改状态**：HTTP 非 200、超时、非法 JSON 只记事件，状态保持不变。
7. 并发采样：`POST /api/sample` 立即入队线程池并返回 `job_id`（HTTP 202）。

状态判定：`streak = 0` → 正常；`0 < streak < wait_seconds` → 待触发；
`streak >= wait_seconds` → 告警。

## 用 Docker Compose 启动

```bash
docker compose up --build
# 演练页  http://localhost:8080
# 替身    http://localhost:9091/config （也可直接 curl 验证）
```

页面上可切换替身体例（healthy / one_tight / multi_tight / node1_root_only / fail）、
设置全局回包延迟、单次采样附加延迟（制造乱序）。规则保存在命名卷
`drill-data` 的 `rules.json` 中。

## 本地无 Docker 演练

```bash
# 首次：准备 venv（仓库环境无 pip 时可先 bootstrap）
python3 -m venv --without-pip .venv
.venv/bin/python get-pip.py            # 按需
.venv/bin/pip install -r requirements.txt

./tests/run_drill.sh                    # 起两进程 + 黑盒测试 + 自动收尾
```

## API 一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/api/state` | 规则、版本、目标状态、最近事件 |
| POST | `/api/rules` | 保存规则（不等回包；body: `expr`, `wait_seconds`） |
| POST | `/api/sample` | 并发采样，立即返回 `job_id`（可选 `delay_ms`） |
| GET | `/api/jobs` | 采样任务结果（accepted / stale_version / stale_order / failed / in_flight） |
| GET/POST | `/api/mock/config` | 替身配置代理 |
| GET | `http://mock:9091/query?query=...&delay_ms=...` | Prometheus instant query 替身 |

## 目录

```
app/web.py             演练页与状态机
app/mock.py            Prometheus 即时查询替身（可切换样例/延迟/失败）
app/static/index.html  单页前端（原生 JS，1s 轮询）
tests/test_drill.py    黑盒端到端断言（换版、乱序、失败、清零、并发等）
docker-compose.yml     drill(8080) + mock(9091)
```
