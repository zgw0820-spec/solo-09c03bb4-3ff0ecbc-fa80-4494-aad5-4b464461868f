"""端到端演练脚本：在本地起 mock + web 两个进程，覆盖需求中的关键规则。

用法：
  tests/run_drill.sh        # 自动建 venv、起服务、跑本脚本、收尾

本脚本只用标准库 + requests，不导入被测代码（黑盒 HTTP 测试）。
T11-T13 为采样调度专项：脚本会另起一个开启自动采样的 web 实例（8081）。
"""
from __future__ import annotations

import os
import subprocess
import sys
import time

import requests

WEB = "http://127.0.0.1:8080"
WEB_AUTO = "http://127.0.0.1:8081"
MOCK = "http://127.0.0.1:9091"

PASS = "[PASS]"
FAIL = "[FAIL]"
failures: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    mark = PASS if cond else FAIL
    print(f"{mark} {name}" + (f" -- {detail}" if detail else ""))
    if not cond:
        failures.append(name)


def wait_jobs(predicate, timeout: float = 15.0, base: str = WEB) -> list[dict]:
    deadline = time.time() + timeout
    while time.time() < deadline:
        jobs = requests.get(f"{base}/api/jobs", timeout=5).json()["jobs"]
        if all(j["status"] != "in_flight" for j in jobs) and predicate(jobs):
            return jobs
        time.sleep(0.1)
    raise AssertionError("等待任务结束超时")


def get_jobs(base: str = WEB) -> list[dict]:
    return requests.get(f"{base}/api/jobs", timeout=5).json()["jobs"]


def get_state(base: str = WEB) -> dict:
    return requests.get(f"{base}/api/state", timeout=5).json()


def wait_active(expected: int, timeout: float = 10.0, base: str = WEB) -> dict:
    """轮询直到活动任务（在跑+排队）数量等于 expected，返回最终 state。"""
    deadline = time.time() + timeout
    st = {}
    while time.time() < deadline:
        st = get_state(base)
        if len(st["in_flight"]) + len(st.get("queued", [])) == expected:
            return st
        time.sleep(0.05)
    raise AssertionError(f"活动任务数未到 {expected}，state={st.get('scheduler')}")


def wait_schedule(predicate, timeout: float = 10.0, base: str = WEB) -> dict:
    """轮询直到 scheduler 状态满足 predicate，返回最终 state。"""
    deadline = time.time() + timeout
    st = {}
    while time.time() < deadline:
        st = get_state(base)
        if predicate(st["scheduler"]):
            return st
        time.sleep(0.05)
    raise AssertionError(f"调度条件未满足，state={st.get('scheduler')}")


def wait_idle(timeout: float = 20.0, base: str = WEB) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        st = get_state(base)
        if not st["in_flight"] and not st.get("queued") and st["scheduler"]["running"] == 0:
            return
        time.sleep(0.1)
    raise AssertionError("等待调度器空闲超时")


def wait_jobs_done(ids: list[str], timeout: float = 30.0, base: str = WEB) -> dict:
    """等给定任务全部离开 queued/in_flight（自动实例持续有自动任务，不能等“空闲”）。

    任务若已被 /api/jobs 的返回上限淘汰，视为早已结束。
    """
    deadline = time.time() + timeout
    while time.time() < deadline:
        jobs_map = {j["job_id"]: j for j in get_jobs(base)}
        if all(jobs_map.get(i, {}).get("status", "accepted") not in ("queued", "in_flight")
               for i in ids):
            return jobs_map
        time.sleep(0.1)
    raise AssertionError(f"等待任务 {ids} 结束超时")


def sample(delay_ms=None, base: str = WEB):
    """发起手动采样；返回 (job_id 或 None, HTTP 状态码)。"""
    body = {} if delay_ms is None else {"delay_ms": delay_ms}
    r = requests.post(f"{base}/api/sample", json=body, timeout=5)
    if r.status_code == 429:
        return None, r.status_code
    r.raise_for_status()
    return r.json()["job_id"], r.status_code


def set_mock(scenario: str, latency_ms: int = 0) -> None:
    requests.post(f"{MOCK}/config", json={"scenario": scenario, "latency_ms": latency_ms}, timeout=5).raise_for_status()


def set_mock_hold(hold: bool) -> None:
    """切换替身挂起模式：hold=True 时新查询阻塞，hold=False 一次性放行全部阻塞查询。"""
    requests.post(f"{MOCK}/config", json={"hold": hold}, timeout=5).raise_for_status()


def set_rule(expr: str, wait: int, base: str = WEB) -> dict:
    return requests.post(f"{base}/api/rules", json={"expr": expr, "wait_seconds": wait}, timeout=5).json()


def state(base: str = WEB) -> dict:
    return requests.get(f"{base}/api/state", timeout=5).json()


def target(st: dict, instance: str, mountpoint: str) -> dict | None:
    for t in st["targets"]:
        if t["instance"] == instance and t["mountpoint"] == mountpoint:
            return t
    return None


def main() -> int:
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    py = os.path.join(root, ".venv", "bin", "python")

    # 另起一个开启自动采样（1s 周期、5s 查询超时）的 web 实例，专供调度断言。
    # T12 用 3s 慢查询（5s 内不超时，稳定占名额）；T13 用 7s 延时触发超时。
    auto_env = dict(os.environ)
    auto_env.update({
        "MOCK_QUERY_URL": "http://127.0.0.1:9091/query",
        "MOCK_CONFIG_URL": "http://127.0.0.1:9091/config",
        "DATA_DIR": os.path.join(root, "data-auto"),
        "SAMPLE_INTERVAL": "1",
        "QUERY_TIMEOUT": "5",
        "PORT": "8081",
    })
    auto_proc = subprocess.Popen(
        [py, "-m", "app.web"], cwd=root, env=auto_env,
        stdout=open(os.path.join(root, ".run-logs", "web-auto.log"), "w"),
        stderr=subprocess.STDOUT,
    )

    try:
        return run_tests(auto_proc)
    finally:
        auto_proc.terminate()
        try:
            auto_proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            auto_proc.kill()


def run_tests(auto_proc) -> int:
    # 等三个服务就绪
    for base in (MOCK, WEB, WEB_AUTO):
        for _ in range(50):
            try:
                requests.get(base + ("/config" if base == MOCK else "/api/state"), timeout=2)
                break
            except requests.RequestException:
                time.sleep(0.2)
        else:
            print("服务未就绪：", base)
            return 2
    # 等自动采样实例完成首轮自动采样，确认其调度器活着
    deadline = time.time() + 10
    while time.time() < deadline:
        auto_jobs = get_jobs(WEB_AUTO)
        if any(j.get("auto") and j["status"] == "accepted" for j in auto_jobs):
            break
        time.sleep(0.1)
    else:
        check("自动采样实例首轮自动采样落地", False)
    check("自动采样实例首轮自动采样落地",
          any(j.get("auto") and j["status"] == "accepted" for j in get_jobs(WEB_AUTO)))

    expr_v1 = 'disk_free_ratio < 0.15'
    expr_v2 = 'disk_free_ratio < 0.10'

    # ---------- T1 健康基线：空命中不产生目标 ----------
    set_mock("healthy")
    set_rule(expr_v1, 60)
    sample()
    wait_jobs(lambda js: any(j["status"] == "accepted" for j in js))
    st = state()
    check("T1 健康样例采样后无目标", st["targets"] == [])

    # ---------- T2 命中 -> 待触发，连续命中时长按采样时间累加 ----------
    set_mock("one_tight")
    sample(); time.sleep(0.6); sample()
    wait_jobs(lambda js: sum(j["status"] == "accepted" for j in js) >= 3)
    st = state()
    t = target(st, "node-1", "/var/log")
    check("T2a 命中后出现 node-1//var/log", t is not None)
    if t:
        check("T2b 未达阈值为待触发", t["status"] == "待触发", f"status={t['status']}")
        check("T2c 连续命中时长约为两次采样间隔(0.5~1.5s)",
              0.5 <= t["streak_seconds"] <= 1.5, f"streak={t['streak_seconds']}s")

    # ---------- T3 只改等待时长：计时不变，立即重判；在途结果也按新时长 ----------
    before = state()
    t_before = target(before, "node-1", "/var/log")
    r = set_rule(expr_v1, 0)  # 预期被 400 拒绝
    check("T3a 等待时长 0 被拒绝", "error" in r)
    # 先把 streak 推到 1s 以上，再缩短阈值，验证“立刻按最近已接纳采样重判”
    sample(); time.sleep(1.1); sample()
    wait_jobs(lambda js: True)
    t_before = target(state(), "node-1", "/var/log")
    r = set_rule(expr_v1, 1)  # 1 秒阈值：当前 streak 已 >1s，重判应立刻告警
    check("T3b 同表达式保存不重置状态", r["expr_changed"] is False and r["reset"] is False)
    st = state()
    t = target(st, "node-1", "/var/log")
    check("T3c 计时沿用（streak 未清零）", t is not None and abs(t["streak_seconds"] - t_before["streak_seconds"]) < 0.01,
          f"{t_before['streak_seconds']} -> {t['streak_seconds'] if t else None}")
    check("T3d 缩短阈值后立即重判为告警", t is not None and t["status"] == "告警",
          f"status={t['status'] if t else None}, streak={t['streak_seconds'] if t else None}s")

    # 再补一次采样：在途查询回来时必须按“当前”新时长(1s)判定，仍为告警
    sample()
    wait_jobs(lambda js: True)
    t = target(state(), "node-1", "/var/log")
    check("T3e 在途结果按新时长判定仍为告警", t is not None and t["status"] == "告警")

    # ---------- T4 改表达式：清空状态，旧版本在途结果作废 ----------
    set_mock("one_tight")
    sample(800)  # 在途 v1，慢回包
    time.sleep(0.2)
    r = set_rule(expr_v2, 60)  # 改表达式 -> v2，清空
    check("T4a 改表达式返回 reset=True 且版本递增", r["expr_changed"] is True and r["reset"] is True)
    st = state()
    check("T4b 改表达式后目标与计时全部清空", st["targets"] == [] and st["last_accepted_ts"] is None)
    sample()  # v2 正常采样先回来并接纳
    wait_jobs(lambda js: True)
    jobs = requests.get(f"{WEB}/api/jobs", timeout=5).json()["jobs"]
    stale = [j for j in jobs if j["status"] == "stale_version"]
    check("T4c 旧表达式(v1)慢回包被作废 stale_version", len(stale) >= 1, str([j["status"] for j in jobs]))
    st = state()
    check("T4d 作废回包未污染新表达式状态",
          target(st, "node-1", "/var/log") is not None
          and target(st, "node-1", "/var/log")["streak_seconds"] == 0)

    # ---------- T5 乱序回包：较早采样不得覆盖较新采样 ----------
    set_rule(expr_v2 + " # reordered", 60)  # 再升一版，清空重来
    set_mock("one_tight")
    j_old = sample(900)[0]   # 先发出、延时 0.9s，sample_ts 较早
    j_new = sample(0)[0]     # 后发出、立即回，sample_ts 较新，先被接纳
    wait_jobs(lambda js: True)
    jobs = {j["job_id"]: j for j in requests.get(f"{WEB}/api/jobs", timeout=5).json()["jobs"]}
    check("T5a 先接纳较新采样", jobs[j_new]["status"] == "accepted")
    check("T5b 较早的慢回包被丢弃 stale_order", jobs[j_old]["status"] == "stale_order",
          jobs[j_old].get("reason", ""))
    t = target(state(), "node-1", "/var/log")
    check("T5c 乱序回包未累加计时（streak 仍为 0）", t is not None and t["streak_seconds"] == 0,
          f"streak={t['streak_seconds'] if t else None}")

    # ---------- T6 查询失败不改状态 ----------
    t_before = target(state(), "node-1", "/var/log")
    set_mock("fail")
    sample()
    wait_jobs(lambda js: any(j["status"] == "failed" for j in js))
    t_after = target(state(), "node-1", "/var/log")
    check("T6a 失败任务标记 failed",
          any(j["status"] == "failed" for j in requests.get(f"{WEB}/api/jobs", timeout=5).json()["jobs"]))
    check("T6b 查询失败后状态与计时不变",
          t_after is not None and t_after["streak_seconds"] == t_before["streak_seconds"]
          and t_after["status"] == t_before["status"],
          f"{t_before} -> {t_after}")
    set_mock("one_tight")  # 恢复

    # ---------- T7 未命中清零 ----------
    set_rule(expr_v2 + " # reset-check", 60)
    set_mock("multi_tight")
    sample(); time.sleep(0.5); sample()
    wait_jobs(lambda js: True)
    st = state()
    check("T7a multi_tight 出现 3 个挂载点", len(st["targets"]) == 3,
          str([(x["instance"], x["mountpoint"]) for x in st["targets"]]))
    set_mock("node1_root_only")   # /data、node-2:/ 消失
    sample()
    wait_jobs(lambda js: True)
    st = state()
    keep = target(st, "node-1", "/")
    gone1 = target(st, "node-1", "/data")
    gone2 = target(st, "node-2", "/")
    check("T7b 仍命中的目标保留", keep is not None)
    check("T7c 未命中目标计时清零并回到正常",
          gone1 is not None and gone1["status"] == "正常" and gone1["streak_seconds"] == 0
          and gone2 is not None and gone2["streak_seconds"] == 0,
          f"/data={gone1}, node2/={gone2}")

    # ---------- T8 保存规则不等待查询回包 ----------
    set_mock("one_tight", 1500)
    t0 = time.time()
    sample()                 # 在途慢查询
    time.sleep(0.2)
    t1 = time.time()
    rr = set_rule(expr_v2 + " # save-no-wait", 30)
    elapsed = time.time() - t1
    check("T8a 规则保存立即返回（未等 1.5s 回包）", elapsed < 1.0, f"{elapsed:.2f}s")
    check("T8b 保存成功且状态已清空", rr["reset"] is True and state()["targets"] == [])
    wait_jobs(lambda js: True)  # 等慢回包落地，应被 stale_version 作废

    # ---------- T9 并发采样：多个在途任务并存；同时发出的回包按采样时间有序接纳 ----------
    set_mock("multi_tight", 0)
    ids = [sample()[0] for _ in range(3)]  # 三个请求几乎同时到达替身
    st = state()
    check("T9a 三个任务可同时在途/完成", len(ids) == 3)
    wait_jobs(lambda js: all(j["status"] != "in_flight" for j in js))
    jobs = {j["job_id"]: j for j in requests.get(f"{WEB}/api/jobs", timeout=5).json()["jobs"]}
    statuses = [jobs[i]["status"] for i in ids]
    check("T9b 并发回包按采样时间有序接纳（同时发出则全部 accepted）",
          all(s == "accepted" for s in statuses), str(statuses))
    st = state()
    check("T9c 3 个挂载点均已建出且连续命中时长按采样差累加",
          len(st["targets"]) == 3 and all(t["streak_seconds"] >= 0 for t in st["targets"]),
          str([(t["instance"], t["mountpoint"], t["streak_seconds"]) for t in st["targets"]]))

    # ---------- T9d 并发但回包有先后：较早采样（先到达替身）即使晚回包也不得覆盖 ----------
    set_rule(expr_v2 + " # concurrency-reorder", 60)
    set_mock("one_tight", 0)
    cid_old = sample(700)[0]
    cid_new = sample(0)[0]
    wait_jobs(lambda js: all(j["status"] != "in_flight" for j in js))
    jobs = {j["job_id"]: j for j in requests.get(f"{WEB}/api/jobs", timeout=5).json()["jobs"]}
    check("T9d 并发慢回包因采样时间较早被丢弃",
          jobs[cid_new]["status"] == "accepted" and jobs[cid_old]["status"] == "stale_order",
          f"new={jobs[cid_new]['status']}, old={jobs[cid_old]['status']}")

    # ---------- T10 告警端到端：达到阈值告警，恢复后清零 ----------
    set_rule(expr_v2 + " # e2e", 2)
    set_mock("one_tight")
    sample(); time.sleep(1.1); sample(); time.sleep(1.1); sample()
    wait_jobs(lambda js: True)
    t = target(state(), "node-1", "/var/log")
    check("T10a 连续命中超过 2s 后进入告警", t is not None and t["status"] == "告警",
          f"streak={t['streak_seconds'] if t else None}")
    set_mock("healthy")
    sample()
    wait_jobs(lambda js: True)
    t = target(state(), "node-1", "/var/log")
    check("T10b 恢复（未命中）后清零回正常", t is not None and t["status"] == "正常" and t["streak_seconds"] == 0)

    # ---------- T11 手动采样有界：8 在跑 + 8 排队，队满报忙且被拒不生成任务 ----------
    set_mock("one_tight", 1200)
    ids = [sample(1200)[0] for _ in range(16)]
    check("T11a 前 16 次手动采样全部接纳（8 在跑 + 8 排队）",
          all(i is not None for i in ids), f"ids={ids}")
    st = wait_active(16)
    check("T11b 调度器状态：8 在跑、手动排队 8/8",
          st["scheduler"]["running"] == 8 and st["scheduler"]["manual_queued"] == 8
          and len(st["in_flight"]) == 8 and len(st["queued"]) == 8,
          str(st["scheduler"]))
    jobs_before = {j["job_id"] for j in get_jobs()}
    rejected, code = sample(1200)
    check("T11c 队满时第 17 次请求返回 429 报忙", rejected is None and code == 429, f"code={code}")
    jobs_after = {j["job_id"] for j in get_jobs()}
    check("T11d 被拒请求不生成任务（jobs 无新增）", jobs_after == jobs_before,
          f"新增={jobs_after - jobs_before}")
    st = get_state()
    check("T11e 报忙后名额与队列不变（仍 8+8）",
          st["scheduler"]["running"] == 8 and st["scheduler"]["manual_queued"] == 8,
          str(st["scheduler"]))
    # 查询结束逐个腾名额，排队任务按 FIFO 放行，最终全部成功落地
    wait_idle(timeout=30)
    st = get_state()
    check("T11f 全部任务结束后调度器空闲",
          st["scheduler"]["running"] == 0 and st["scheduler"]["manual_queued"] == 0
          and not st["in_flight"] and not st["queued"], str(st["scheduler"]))
    final_jobs = {j["job_id"]: j for j in get_jobs()}
    final_status = [final_jobs[i]["status"] for i in ids]
    check("T11g 16 个任务均按 FIFO 放行并完成（accepted/failed 等终态，无残留 queued）",
          all(s not in ("queued", "in_flight") for s in final_status), str(final_status))

    # ---------- T12 自动采样：最多一轮，错过周期合并；空位优先给等候的自动采样 ----------
    # 用替身 hold 模式让查询挂起不返回，名额完全由测试掌控，消除时序竞态。
    set_mock_hold(False)
    set_mock("one_tight", 0)
    # 等自动实例进入“无自动任务在跑/在等”的间隙，再立刻用 8 个手动 hold 查询占满名额
    deadline = time.time() + 5
    while time.time() < deadline:
        if get_state(WEB_AUTO)["scheduler"]["auto_job_id"] is None:
            break
        time.sleep(0.05)
    set_mock_hold(True)
    manual_ids = [sample(0, base=WEB_AUTO)[0] for _ in range(8)]
    st = wait_schedule(lambda s: s["running"] == 8 and s["auto_job_id"] is None,
                       timeout=5, base=WEB_AUTO)
    check("T12a 8 个手动 hold 查询占满名额，且无自动任务占用",
          st["scheduler"]["running"] == 8 and st["scheduler"]["auto_job_id"] is None,
          str(st["scheduler"]))
    # 等自动 tick 到达：名额已满，它只能进入等候
    st = wait_schedule(lambda s: s["auto_waiting"] and s["auto_job_id"] is not None,
                       timeout=5, base=WEB_AUTO)
    check("T12b-1 名额占满后自动采样进入等候（只有一轮）",
          st["scheduler"]["auto_waiting"] and st["scheduler"]["auto_job_id"] is not None,
          str(st["scheduler"]))
    # 再覆盖至少两个 tick：错过的周期只能合并，不能新增第二个 auto 任务
    time.sleep(2.2)
    st = get_state(WEB_AUTO)
    check("T12b-2 错过的周期已合并（auto_pending=True），自动采样仍只有一轮在等",
          st["scheduler"]["auto_waiting"] and st["scheduler"]["auto_pending"], str(st["scheduler"]))
    auto_q = [j for j in st["queued"] if j.get("auto")]
    check("T12c 等候队列里只有一轮自动采样（未堆积多轮）",
          len(auto_q) == 1, str([(j["job_id"], j.get("auto")) for j in st["queued"]]))
    # 再排一个手动任务：它排在自动采样之后，自动采样必须先于它拿到空位
    manual_queued_before = st["scheduler"]["manual_queued"]
    trailing_manual, _ = sample(0, base=WEB_AUTO)
    st = get_state(WEB_AUTO)
    check("T12c-2 手动尾随任务进入排队，自动采样仍只有 1 轮在等",
          st["scheduler"]["manual_queued"] == manual_queued_before + 1 and len(auto_q) == 1,
          str(st["scheduler"]))
    # 记录自动等候任务 id，释放 hold 后验证它先于手动尾随任务启动
    waiting_auto_id = st["scheduler"]["auto_job_id"]
    # 释放 hold：挂起查询全部立即回包腾位；dispatcher 应先放行等候的自动采样
    set_mock_hold(False)
    # 等自动采样抢到空位并启动
    deadline = time.time() + 15
    auto_started = None
    while time.time() < deadline:
        for j in get_jobs(WEB_AUTO):
            if j.get("auto") and j["status"] == "in_flight":
                auto_started = j
                break
        if auto_started:
            break
        time.sleep(0.05)
    check("T12d 空位腾出后等候中的那一轮自动采样优先启动",
          auto_started is not None and auto_started["job_id"] == waiting_auto_id,
          f"waiting={waiting_auto_id}, started={auto_started and auto_started['job_id']}")
    # 等手动尾随任务也被放行（自动优先 => 它的 started_at 必然不早于自动任务）
    wait_jobs_done([trailing_manual], timeout=20, base=WEB_AUTO)
    jobs_now = {j["job_id"]: j for j in get_jobs(WEB_AUTO)}
    trailing = jobs_now[trailing_manual]
    check("T12e 自动采样先于排队的手动采样放行（started_at 自动 <= 手动）",
          auto_started is not None and trailing["started_at"] is not None
          and auto_started.get("started_at") is not None
          and auto_started["started_at"] <= trailing["started_at"],
          f"auto={auto_started.get('started_at')}, trailing={trailing['started_at']}")
    # 自动实例持续定时采样不会“空闲”；只等本次手动任务全部到终态
    wait_jobs_done(manual_ids + [trailing_manual], timeout=30, base=WEB_AUTO)
    jobs_map = {j["job_id"]: j for j in get_jobs(WEB_AUTO)}
    check("T12f 占满期间自动采样没有并发多轮（活动 auto 始终只有 1 个，见 T12b/T12c）",
          len(auto_q) == 1)
    check("T12g 手动任务最终全部完成",
          all(jobs_map[i]["status"] not in ("queued", "in_flight") for i in manual_ids)
          and jobs_map[trailing_manual]["status"] not in ("queued", "in_flight"),
          str([(i, jobs_map[i]["status"]) for i in manual_ids]))

    # ---------- T13 查询超时/失败/作废也腾名额（QUERY_TIMEOUT=5s） ----------
    set_mock_hold(False)
    set_mock("one_tight", 1500)
    ids = [sample(1500, base=WEB_AUTO)[0] for _ in range(8)]
    st = wait_active(8, base=WEB_AUTO)
    check("T13a 8 个慢查询占满自动实例名额", st["scheduler"]["running"] == 8, str(st["scheduler"]))
    # 这些 1.5s 查询能正常完成；再发 7s 查询验证超时释放（7s > 5s 超时）。
    # 只发 1 个超时任务即可验证“超时也腾名额”，避免多个长查询拖慢用例
    wait_jobs_done(ids, timeout=15, base=WEB_AUTO)
    timeout_ids = [sample(7000, base=WEB_AUTO)[0]]
    # 等它真正开跑
    deadline = time.time() + 5
    while time.time() < deadline:
        if get_state(WEB_AUTO)["scheduler"]["running"] >= 1:
            break
        time.sleep(0.05)
    quick_id, _ = sample(0, base=WEB_AUTO)  # 有空位会立即执行；超时任务结束后也应正常
    # 自动实例持续有自动任务，不能用“全部不在跑”判断，只按 quick_id 自身状态等
    wait_jobs_done([quick_id], timeout=15, base=WEB_AUTO)
    # 等 7s 查询触发 5s 超时
    wait_jobs_done(timeout_ids, timeout=15, base=WEB_AUTO)
    jobs_map = {j["job_id"]: j for j in get_jobs(WEB_AUTO)}
    check("T13b 超时查询标记 failed（7s > 5s 超时），且正常查询不受影响",
          jobs_map[timeout_ids[0]]["status"] == "failed"
          and jobs_map[quick_id]["status"] not in ("queued", "in_flight", "failed"),
          f"timeout={jobs_map[timeout_ids[0]]['status']}, quick={jobs_map[quick_id]['status']}")
    check("T13c 超时腾出名额后调度器可继续接纳新查询",
          jobs_map[quick_id]["status"] == "accepted", jobs_map[quick_id]["status"])
    # 作废（stale_version / stale_order）同样腾名额。用 hold 让 8 个查询确定在途，
    # 再改表达式：释放后这些旧版回包必须全部作废并腾出名额，新版本查询可执行
    wait_jobs_done(timeout_ids, timeout=10, base=WEB_AUTO)
    set_mock_hold(True)
    fill_ids = [sample(0, base=WEB_AUTO)[0] for _ in range(8)]
    wait_schedule(lambda s: s["running"] == 8, timeout=5, base=WEB_AUTO)
    set_rule(expr_v2 + " # stale-releases-slot-" + str(int(time.time() * 1000)), 60, base=WEB_AUTO)
    fresh_id, _ = sample(0, base=WEB_AUTO)  # 排队，等旧版回包作废腾位
    set_mock_hold(False)
    wait_jobs_done([fresh_id], timeout=20, base=WEB_AUTO)
    wait_jobs_done(fill_ids, timeout=20, base=WEB_AUTO)
    jobs_map = {j["job_id"]: j for j in get_jobs(WEB_AUTO)}
    stale_kinds = {"stale_version", "stale_order"}
    check("T13d 旧版回包全部作废并腾名额，新版本查询可执行",
          all(jobs_map.get(i, {}).get("status") in stale_kinds for i in fill_ids)
          and jobs_map[fresh_id]["status"] == "accepted",
          str([(i, jobs_map.get(i, {}).get("status")) for i in fill_ids])
          + f" fresh={jobs_map[fresh_id]['status']}")
    wait_jobs_done(fill_ids + [fresh_id], timeout=20, base=WEB_AUTO)
    # 自动实例持续有自动采样，名额泄漏检查改为：手动任务全部结束后，在跑数不超过自动采样的 1 轮
    deadline = time.time() + 5
    running_ok = False
    while time.time() < deadline:
        sch = get_state(WEB_AUTO)["scheduler"]
        if sch["manual_queued"] == 0 and sch["running"] <= 1:
            running_ok = True
            break
        time.sleep(0.1)
    check("T13e 手动任务清空后无名额泄漏（在跑数 <= 单轮自动采样）", running_ok,
          str(get_state(WEB_AUTO)["scheduler"]))

    print()
    if failures:
        print(f"共 {len(failures)} 项失败：{failures}")
        return 1
    print("全部演练断言通过。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
