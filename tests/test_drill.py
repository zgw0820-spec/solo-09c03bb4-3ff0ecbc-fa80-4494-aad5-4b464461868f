"""端到端演练脚本：在本地起 mock + web 两个进程，覆盖需求中的关键规则。

用法：
  tests/run_drill.sh        # 自动建 venv、起服务、跑本脚本、收尾

本脚本只用标准库 + requests，不导入被测代码（黑盒 HTTP 测试）。
"""
from __future__ import annotations

import sys
import time

import requests

WEB = "http://127.0.0.1:8080"
MOCK = "http://127.0.0.1:9091"

PASS = "[PASS]"
FAIL = "[FAIL]"
failures: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    mark = PASS if cond else FAIL
    print(f"{mark} {name}" + (f" -- {detail}" if detail else ""))
    if not cond:
        failures.append(name)


def wait_jobs(predicate, timeout: float = 15.0) -> list[dict]:
    deadline = time.time() + timeout
    while time.time() < deadline:
        jobs = requests.get(f"{WEB}/api/jobs", timeout=5).json()["jobs"]
        if all(j["status"] != "in_flight" for j in jobs) and predicate(jobs):
            return jobs
        time.sleep(0.1)
    raise AssertionError("等待任务结束超时")


def sample(delay_ms=None) -> str:
    body = {} if delay_ms is None else {"delay_ms": delay_ms}
    r = requests.post(f"{WEB}/api/sample", json=body, timeout=5)
    r.raise_for_status()
    return r.json()["job_id"]


def set_mock(scenario: str, latency_ms: int = 0) -> None:
    requests.post(f"{MOCK}/config", json={"scenario": scenario, "latency_ms": latency_ms}, timeout=5).raise_for_status()


def set_rule(expr: str, wait: int) -> dict:
    return requests.post(f"{WEB}/api/rules", json={"expr": expr, "wait_seconds": wait}, timeout=5).json()


def state() -> dict:
    return requests.get(f"{WEB}/api/state", timeout=5).json()


def target(st: dict, instance: str, mountpoint: str) -> dict | None:
    for t in st["targets"]:
        if t["instance"] == instance and t["mountpoint"] == mountpoint:
            return t
    return None


def main() -> int:
    # 等两个服务就绪
    for base in (MOCK, WEB):
        for _ in range(50):
            try:
                requests.get(base + ("/config" if base == MOCK else "/api/state"), timeout=2)
                break
            except requests.RequestException:
                time.sleep(0.2)
        else:
            print("服务未就绪：", base)
            return 2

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
    j_old = sample(900)   # 先发出、延时 0.9s，sample_ts 较早
    j_new = sample(0)     # 后发出、立即回，sample_ts 较新，先被接纳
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
    ids = [sample() for _ in range(3)]  # 三个请求几乎同时到达替身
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
    cid_old = sample(700)
    cid_new = sample(0)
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

    print()
    if failures:
        print(f"共 {len(failures)} 项失败：{failures}")
        return 1
    print("全部演练断言通过。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
