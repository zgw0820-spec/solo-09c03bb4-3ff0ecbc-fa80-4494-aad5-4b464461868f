"""磁盘余量告警演练页（Flask）。

状态机要点（与需求逐条对应）：

1. 查询返回的挂载点视为“命中”，用采样时间计算连续命中时长；未命中即清零。
2. 保存规则不等待查询回包：保存接口只更新内存/磁盘上的规则，立刻返回。
3. 改表达式 -> 清空全部告警与计时，expr_version 递增，旧版本在途结果作废。
4. 只改等待时长 -> 沿用计时，立刻按最近一次已接纳采样重新判定；
   且在途结果回来时也用新时长（判定时读当前规则，而非快照）。
5. 较早的采样（sample_ts 较小）不得覆盖已接纳的较新采样 -> 直接丢弃。
6. 查询失败不改任何状态。
7. 并发采样：每次 /api/sample 立即入队线程池，接口先返回 job_id。
"""

from __future__ import annotations

import json
import os
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import requests
from flask import Flask, jsonify, request, send_from_directory

MOCK_QUERY_URL = os.environ.get("MOCK_QUERY_URL", "http://127.0.0.1:9091/query")
MOCK_CONFIG_URL = os.environ.get("MOCK_CONFIG_URL", "http://127.0.0.1:9091/config")
DATA_DIR = os.environ.get("DATA_DIR", "/data")
# 自动定时采样秒数；<=0 表示关闭（测试时用）
SAMPLE_INTERVAL = float(os.environ.get("SAMPLE_INTERVAL", "3"))
# 单次查询超时（秒），超时等同查询失败
QUERY_TIMEOUT = float(os.environ.get("QUERY_TIMEOUT", "10"))

RULES_PATH = os.path.join(DATA_DIR, "rules.json")

DEFAULT_RULE = {
    "expr": 'disk_free_bytes{job="node"} / disk_total_bytes{job="node"} < 0.15',
    "wait_seconds": 60,
}

STATUS_OK = "正常"
STATUS_PENDING = "待触发"
STATUS_ALERT = "告警"


def now_ms() -> int:
    return int(time.time() * 1000)


def iso(ms: int | None) -> str | None:
    if ms is None:
        return None
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime(
        "%Y-%m-%d %H:%M:%S.%f"
    )[:-3]


def target_key(metric: dict) -> str:
    """以 实例 + 挂载点 作为目标的唯一键。"""
    return f"{metric.get('instance', '?')}||{metric.get('mountpoint', '?')}"


def create_app() -> Flask:
    app = Flask(__name__, static_folder=None)

    os.makedirs(DATA_DIR, exist_ok=True)

    # ---------- 进程内共享状态（全部在 state_lock 下读写） ----------
    state_lock = threading.RLock()
    rule = dict(DEFAULT_RULE)
    expr_version = 1                 # 表达式版本：每次改表达式 +1，旧在途结果作废
    targets: dict[str, dict] = {}    # key -> 目标状态
    last_accepted_ts: int | None = None   # 最近一次“已接纳”采样的 sample_ts
    events: list[dict] = []          # 环形事件日志（最多保留 200 条）
    jobs: dict[str, dict] = {}       # 在途/历史采样任务

    def load_rule() -> None:
        nonlocal rule
        try:
            with open(RULES_PATH, "r", encoding="utf-8") as fh:
                saved = json.load(fh)
            if isinstance(saved, dict):
                rule = {
                    "expr": str(saved.get("expr", DEFAULT_RULE["expr"])),
                    "wait_seconds": int(saved.get("wait_seconds", DEFAULT_RULE["wait_seconds"])),
                }
        except (FileNotFoundError, ValueError, OSError):
            pass

    def persist_rule_locked() -> None:
        """调用方已持有 state_lock。写盘失败不影响内存规则生效。"""
        try:
            tmp = RULES_PATH + ".tmp"
            with open(tmp, "w", encoding="utf-8") as fh:
                json.dump(rule, fh, ensure_ascii=False, indent=2)
            os.replace(tmp, RULES_PATH)
        except OSError as exc:
            push_event_locked("error", f"规则写盘失败：{exc}")

    def push_event_locked(kind: str, message: str) -> None:
        events.append({"ts": now_ms(), "kind": kind, "message": message})
        if len(events) > 200:
            del events[: len(events) - 200]

    def rejudge_locked(t: dict, current_wait: int) -> None:
        """按当前等待时长重判单个目标。待触发/告警都保留计时，正常已清零。"""
        if t["streak_ms"] <= 0:
            t["status"] = STATUS_OK
        elif t["streak_ms"] >= current_wait * 1000:
            t["status"] = STATUS_ALERT
        else:
            t["status"] = STATUS_PENDING

    load_rule()

    # ---------- 采样任务 ----------
    executor = ThreadPoolExecutor(max_workers=8, thread_name_prefix="sampler")

    def run_query(job_id: str, version: int, delay_ms: int | None) -> None:
        """在工作线程中向替身发起一次即时查询，并按规则接纳结果。"""
        try:
            resp = requests.get(
                MOCK_QUERY_URL,
                params={"query": rule_snapshot_expr(version), "delay_ms": delay_ms},
                timeout=QUERY_TIMEOUT,
            )
        except requests.RequestException as exc:
            accept_failure(job_id, version, f"查询异常：{type(exc).__name__}")
            return
        if resp.status_code != 200:
            accept_failure(job_id, version, f"查询返回 HTTP {resp.status_code}")
            return
        try:
            payload = resp.json()
        except ValueError:
            accept_failure(job_id, version, "查询回包不是合法 JSON")
            return
        # 替身把“采样时间”（请求到达替身的时刻）放在响应头，模拟真实采样时刻
        hdr = resp.headers.get("X-Mock-Sample-Ts")
        try:
            sample_ts = int(hdr) if hdr else now_ms()
        except (TypeError, ValueError):
            sample_ts = now_ms()
        accept_result(job_id, version, sample_ts, payload)

    def rule_snapshot_expr(version: int) -> str:
        with state_lock:
            return rule["expr"]

    def accept_failure(job_id: str, version: int, reason: str) -> None:
        """查询失败：不改任何状态，只记录事件与任务结果。"""
        with state_lock:
            jobs[job_id] = {
                "status": "failed",
                "version": version,
                "finished_at": now_ms(),
                "reason": reason,
            }
            push_event_locked("query_failed", f"采样失败（不改状态）：{reason}")

    def accept_result(job_id: str, version: int, sample_ts: int, payload: dict) -> None:
        nonlocal last_accepted_ts
        with state_lock:
            # 规则 3：表达式已改版，旧版本结果作废
            if version != expr_version:
                jobs[job_id] = {
                    "status": "stale_version",
                    "version": version,
                    "finished_at": now_ms(),
                    "sample_ts": sample_ts,
                    "reason": f"表达式已变更为 v{expr_version}，v{version} 结果作废",
                }
                push_event_locked(
                    "stale",
                    f"丢弃 v{version} 旧表达式回包（当前 v{expr_version}，sample_ts={iso(sample_ts)}）",
                )
                return

            # 规则 5：较早的采样不得覆盖已接纳的较新采样
            if last_accepted_ts is not None and sample_ts < last_accepted_ts:
                jobs[job_id] = {
                    "status": "stale_order",
                    "version": version,
                    "finished_at": now_ms(),
                    "sample_ts": sample_ts,
                    "reason": f"乱序回包：sample_ts={iso(sample_ts)} 早于最近接纳 {iso(last_accepted_ts)}，丢弃",
                }
                push_event_locked(
                    "stale",
                    f"丢弃乱序回包（{iso(sample_ts)} < {iso(last_accepted_ts)}）",
                )
                return

            result = payload.get("data", {}).get("result", [])
            hit_keys: set[str] = set()
            for item in result:
                metric = item.get("metric", {})
                key = target_key(metric)
                hit_keys.add(key)
                t = targets.get(key)
                if t is None:
                    t = {
                        "instance": metric.get("instance", "?"),
                        "mountpoint": metric.get("mountpoint", "?"),
                        "status": STATUS_OK,
                        "streak_ms": 0,
                        "first_hit_ts": None,
                        "last_sample_ts": None,
                        "last_seen_hit": False,
                    }
                    targets[key] = t

                if t["last_sample_ts"] is None:
                    # 首次命中：连续命中从本次采样时刻起算
                    t["first_hit_ts"] = sample_ts
                    t["streak_ms"] = 0
                else:
                    # 用采样时间差累加连续命中时长
                    gap = sample_ts - t["last_sample_ts"]
                    if t["last_seen_hit"] and gap >= 0:
                        t["streak_ms"] += gap
                    else:
                        # 上次未命中（或时间倒流）：重新起算
                        t["first_hit_ts"] = sample_ts
                        t["streak_ms"] = 0
                t["last_sample_ts"] = sample_ts
                t["last_seen_hit"] = True

            # 规则 1：本轮未命中的已知目标，计时清零
            for key, t in targets.items():
                if key in hit_keys:
                    continue
                if t["last_sample_ts"] is not None and t["last_sample_ts"] >= sample_ts:
                    # 防御：目标的最近采样比本轮还新，不动它
                    continue
                if t["last_seen_hit"] or t["streak_ms"] > 0:
                    push_event_locked(
                        "reset",
                        f"{t['instance']} {t['mountpoint']} 未命中，连续命中计时清零",
                    )
                t["streak_ms"] = 0
                t["first_hit_ts"] = None
                t["last_seen_hit"] = False
                t["last_sample_ts"] = sample_ts
                t["status"] = STATUS_OK

            # 规则 4：判定时读取“当前”等待时长，在途结果自动套用新时长
            current_wait = int(rule["wait_seconds"])
            for key in hit_keys:
                rejudge_locked(targets[key], current_wait)

            last_accepted_ts = sample_ts
            jobs[job_id] = {
                "status": "accepted",
                "version": version,
                "finished_at": now_ms(),
                "sample_ts": sample_ts,
                "hits": sorted(hit_keys),
            }
            push_event_locked(
                "sample",
                f"接纳采样 v{version}（{iso(sample_ts)}），命中 {len(hit_keys)} 个挂载点",
            )

    # ---------- 定时自动采样 ----------
    def scheduler_loop() -> None:
        if SAMPLE_INTERVAL <= 0:
            return
        while True:
            time.sleep(SAMPLE_INTERVAL)
            try:
                enqueue_sample(delay_ms=None, auto=True)
            except Exception as exc:  # pragma: no cover - 防御
                with state_lock:
                    push_event_locked("error", f"自动采样入队失败：{exc}")

    def enqueue_sample(delay_ms: int | None, auto: bool = False) -> str:
        job_id = uuid.uuid4().hex[:12]
        with state_lock:
            version = expr_version
            jobs[job_id] = {
                "status": "in_flight",
                "version": version,
                "enqueued_at": now_ms(),
                "auto": auto,
                "delay_ms": delay_ms,
            }
        # 线程池满时抛出异常，由调用方转 429
        future = executor.submit(run_query, job_id, version, delay_ms)
        with state_lock:
            jobs[job_id]["future"] = "submitted"
        # future 不阻塞保存/查询接口；保留引用避免被回收
        app.config.setdefault("_futures", set()).add(future)
        future.add_done_callback(lambda f: app.config["_futures"].discard(f))
        return job_id

    threading.Thread(target=scheduler_loop, name="auto-sampler", daemon=True).start()

    # ---------- HTTP API ----------
    @app.get("/")
    def index():
        return send_from_directory(
            os.path.join(os.path.dirname(__file__), "static"), "index.html"
        )

    @app.get("/api/state")
    def get_state():
        with state_lock:
            rows = []
            for t in targets.values():
                rows.append(
                    {
                        "instance": t["instance"],
                        "mountpoint": t["mountpoint"],
                        "status": t["status"],
                        "streak_seconds": round(t["streak_ms"] / 1000, 1),
                        "wait_seconds": int(rule["wait_seconds"]),
                        "first_hit_at": iso(t["first_hit_ts"]),
                        "last_sample_at": iso(t["last_sample_ts"]),
                    }
                )
            rows.sort(key=lambda r: (r["instance"], r["mountpoint"]))
            in_flight = [
                {"job_id": jid, "version": j["version"], "enqueued_at": iso(j["enqueued_at"])}
                for jid, j in jobs.items()
                if j["status"] == "in_flight"
            ]
            return jsonify(
                {
                    "rule": dict(rule),
                    "expr_version": expr_version,
                    "last_accepted_ts": iso(last_accepted_ts),
                    "in_flight": in_flight,
                    "targets": rows,
                    "events": list(reversed(events[-30:])),
                }
            )

    @app.post("/api/rules")
    def save_rule():
        """保存规则：不等待任何查询回包，立即返回。"""
        nonlocal expr_version, last_accepted_ts
        body = request.get_json(silent=True) or {}
        new_expr = body.get("expr")
        try:
            new_wait = int(body.get("wait_seconds"))
        except (TypeError, ValueError):
            return jsonify({"error": "wait_seconds 必须是整数秒"}), 400
        if not isinstance(new_expr, str) or not new_expr.strip():
            return jsonify({"error": "expr 不能为空"}), 400
        if new_wait <= 0:
            return jsonify({"error": "wait_seconds 必须大于 0"}), 400

        with state_lock:
            expr_changed = new_expr.strip() != rule["expr"]
            old_version = expr_version
            rule["expr"] = new_expr.strip()
            rule["wait_seconds"] = new_wait

            if expr_changed:
                # 规则 3：改表达式 -> 清空告警与计时；旧版本在途结果回包时作废
                expr_version += 1
                targets.clear()
                last_accepted_ts = None
                persist_rule_locked()
                push_event_locked(
                    "rule",
                    f"表达式变更 v{old_version}->v{expr_version}，已清空全部告警与计时；"
                    f"v{old_version} 在途结果将作废",
                )
                return jsonify(
                    {
                        "ok": True,
                        "expr_changed": True,
                        "expr_version": expr_version,
                        "reset": True,
                    }
                )

            # 规则 4：只改时长 -> 沿用计时，立刻按最近一次已接纳采样重判
            for t in targets.values():
                rejudge_locked(t, new_wait)
            persist_rule_locked()
            push_event_locked(
                "rule",
                f"等待时长改为 {new_wait}s，沿用计时并立即重判（在途结果也按新时长判定）",
            )
            return jsonify(
                {
                    "ok": True,
                    "expr_changed": False,
                    "expr_version": expr_version,
                    "reset": False,
                }
            )

    @app.post("/api/sample")
    def trigger_sample():
        body = request.get_json(silent=True) or {}
        delay_ms = body.get("delay_ms")
        if delay_ms is not None:
            try:
                delay_ms = max(0, int(delay_ms))
            except (TypeError, ValueError):
                return jsonify({"error": "delay_ms 必须是非负整数"}), 400
        try:
            job_id = enqueue_sample(delay_ms)
        except RuntimeError as exc:
            return jsonify({"error": str(exc)}), 429
        return jsonify({"ok": True, "job_id": job_id}), 202

    @app.get("/api/jobs")
    def list_jobs():
        with state_lock:
            out = []
            for jid, j in sorted(jobs.items(), key=lambda kv: kv[1].get("enqueued_at", 0), reverse=True)[:50]:
                out.append(
                    {
                        "job_id": jid,
                        "status": j["status"],
                        "version": j["version"],
                        "sample_ts": iso(j.get("sample_ts")),
                        "reason": j.get("reason"),
                        "enqueued_at": iso(j.get("enqueued_at")),
                        "finished_at": iso(j.get("finished_at")),
                    }
                )
            return jsonify({"jobs": out})

    # ---------- 替身控制代理（网页不跨域直连替身） ----------
    @app.get("/api/mock/config")
    def get_mock_config():
        try:
            r = requests.get(MOCK_CONFIG_URL, timeout=5)
            return (r.content, r.status_code, r.headers.get("Content-Type", "application/json"))
        except requests.RequestException as exc:
            return jsonify({"error": f"替身不可达：{exc}"}), 502

    @app.post("/api/mock/config")
    def set_mock_config():
        body = request.get_json(silent=True) or {}
        try:
            r = requests.post(MOCK_CONFIG_URL, json=body, timeout=5)
            return (r.content, r.status_code, r.headers.get("Content-Type", "application/json"))
        except requests.RequestException as exc:
            return jsonify({"error": f"替身不可达：{exc}"}), 502

    return app


app = create_app()

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8080")))
