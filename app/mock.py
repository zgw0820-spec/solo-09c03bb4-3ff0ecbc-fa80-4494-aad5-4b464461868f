"""本地 Prometheus instant query 替身。

行为：
- GET  /query?query=...&delay_ms=...  延时后返回 Prometheus /api/v1/query 格式结果；
  响应头 X-Mock-Sample-Ts 给出“采样时间”（请求到达替身的时刻，毫秒），
  演练页据此计算连续命中时长与乱序判定。
- GET  /config / POST /config          查看/切换样例、回包延时，或制造失败回包。
"""

from __future__ import annotations

import threading
import time

from flask import Flask, jsonify, request

SCENARIOS = {
    # 全部实例磁盘健康 -> 查询命中为空
    "healthy": {"results": [], "fail": False},
    # 单机单挂载点吃紧
    "one_tight": {
        "results": [
            {"instance": "node-1", "mountpoint": "/var/log", "value": 0.08},
        ],
        "fail": False,
    },
    # 两台机器、三个挂载点吃紧
    "multi_tight": {
        "results": [
            {"instance": "node-1", "mountpoint": "/", "value": 0.05},
            {"instance": "node-1", "mountpoint": "/data", "value": 0.11},
            {"instance": "node-2", "mountpoint": "/", "value": 0.03},
        ],
        "fail": False,
    },
    # 仅 node-1 根分区吃紧（配合 multi_tight 可演示未命中清零）
    "node1_root_only": {
        "results": [
            {"instance": "node-1", "mountpoint": "/", "value": 0.07},
        ],
        "fail": False,
    },
    # 查询失败：回 500，演练页必须保持状态不变
    "fail": {"results": [], "fail": True},
}


def create_app() -> Flask:
    app = Flask(__name__)
    lock = threading.Lock()
    # hold 模式：/query 在延时后继续阻塞，直到配置释放，供测试精确掌控腾位时机
    hold_event = threading.Event()
    state = {
        "scenario": "healthy",
        "latency_ms": 0,  # 全局回包延时，可被单次请求 delay_ms 覆盖
        "hold": False,    # True 时查询阻塞等待 release
    }

    @app.get("/query")
    def query():
        sample_ts = int(time.time() * 1000)  # 采样时刻在“延时之前”固定
        with lock:
            scenario = state["scenario"]
            base_delay = state["latency_ms"]
            cfg = SCENARIOS.get(scenario, SCENARIOS["healthy"])

        delay = request.args.get("delay_ms")
        if delay is not None:
            try:
                base_delay = max(0, int(delay))
            except ValueError:
                pass
        if base_delay:
            time.sleep(base_delay / 1000.0)
        # hold 模式：阻塞到 POST /config {"hold": false} 释放（采样时刻已在前面固定）
        with lock:
            holding = state["hold"]
        if holding:
            hold_event.wait()

        if cfg["fail"]:
            resp = jsonify(
                {"status": "error", "errorType": "unavailable", "error": "mock failure"}
            )
            resp.status_code = 500
            resp.headers["X-Mock-Sample-Ts"] = str(sample_ts)
            return resp

        result = [
            {
                "metric": {
                    "__name__": "disk_free_ratio",
                    "job": "node",
                    "instance": item["instance"],
                    "mountpoint": item["mountpoint"],
                },
                "value": [sample_ts / 1000.0, str(item["value"])],
            }
            for item in cfg["results"]
        ]
        resp = jsonify(
            {
                "status": "success",
                "data": {"resultType": "vector", "result": result},
            }
        )
        resp.headers["X-Mock-Sample-Ts"] = str(sample_ts)
        return resp

    @app.get("/config")
    def get_config():
        with lock:
            return jsonify(
                {
                    "scenario": state["scenario"],
                    "latency_ms": state["latency_ms"],
                    "hold": state["hold"],
                    "available": list(SCENARIOS.keys()),
                }
            )

    @app.post("/config")
    def set_config():
        body = request.get_json(silent=True) or {}
        with lock:
            scenario = body.get("scenario")
            if scenario is not None:
                if scenario not in SCENARIOS:
                    return jsonify({"error": f"未知样例：{scenario}"}), 400
                state["scenario"] = scenario
            if "latency_ms" in body:
                try:
                    state["latency_ms"] = max(0, int(body["latency_ms"]))
                except (TypeError, ValueError):
                    return jsonify({"error": "latency_ms 必须是非负整数"}), 400
            if "hold" in body:
                state["hold"] = bool(body["hold"])
                if state["hold"]:
                    hold_event.clear()
                else:
                    hold_event.set()
            return jsonify({"ok": True, **state})

    return app


app = create_app()

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=9091)
