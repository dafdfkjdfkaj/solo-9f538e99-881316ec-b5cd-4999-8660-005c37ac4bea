"""业务副本（old / new 共用镜像，用 REPLICA_ID 区分）。

- GET  /api/work          模拟业务请求，可按 delay_ms 慢响应
- GET  /api/stream        流式诊断数据：按间隔逐段输出带序号的 NDJSON，末尾带完成标记，
                          可用 fail_at 指定中途断流（不发完成标记）
- GET  /healthz           健康检查（可控制为失效）
- POST /control/health    设置健康状态（模拟健康变化）
- POST /control/delay     设置默认响应延迟（模拟慢响应）
- GET  /state             自身观测：在途、已收、已服务、收到的请求ID（供恰好一次核对）
"""
import asyncio
import json
import os
import time
from collections import deque

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse

REPLICA_ID = os.environ.get("REPLICA_ID", "replica")

app = FastAPI(title=f"replica-{REPLICA_ID}")

healthy = True
default_delay_ms = int(os.environ.get("DEFAULT_DELAY_MS", "100"))
in_flight = 0
received = 0
served = 0
received_ids: deque = deque(maxlen=5000)

# 流式诊断接口的自身观测（与 /api/work 的计数分开，避免破坏既有对账关系）
stream_stats = {"in_flight": 0, "received": 0, "completed": 0, "failed": 0}


@app.get("/api/work")
async def work(request: Request, delay_ms: int | None = None):
    global in_flight, received, served
    d = delay_ms if delay_ms is not None else default_delay_ms
    rid = request.headers.get("x-request-id", "-")
    received += 1
    received_ids.append(rid)
    in_flight += 1
    started = time.time()
    try:
        await asyncio.sleep(max(d, 0) / 1000)
        served += 1
        return {
            "replica": REPLICA_ID,
            "request_id": rid,
            "delay_ms": d,
            "started": round(started, 3),
            "ended": round(time.time(), 3),
        }
    finally:
        in_flight -= 1


@app.get("/api/stream")
async def stream(
    request: Request,
    segments: int = 10,
    interval_ms: int = 200,
    fail_at: int | None = None,
):
    """流式诊断数据：NDJSON，一段一行，收到一段就 flush 一段。

    - `segments`   段数，1..1000（自动夹到区间内）
    - `interval_ms` 段间间隔毫秒，0..60000
    - `fail_at`    指定在第 N 段后中断：不发完成标记，直接关闭连接（模拟上游断流）

    每行：{"seq": 序号(1..N), "replica": 副本, "request_id": 网关请求ID, "ts": 发射时刻}
    完成标记：{"done": true, "replica": ..., "request_id": ..., "segments": N, "ts": ...}
    """
    segments = max(1, min(int(segments), 1000))
    interval = max(0, min(int(interval_ms), 60000)) / 1000
    cut = None if fail_at is None else max(1, min(int(fail_at), segments))
    rid = request.headers.get("x-request-id", "-")
    stream_stats["received"] += 1
    stream_stats["in_flight"] += 1

    async def body():
        completed = False
        try:
            for seq in range(1, segments + 1):
                if seq > 1 and interval:
                    await asyncio.sleep(interval)
                line = {"seq": seq, "replica": REPLICA_ID, "request_id": rid, "ts": time.time()}
                yield (json.dumps(line, ensure_ascii=False) + "\n").encode()
                if cut is not None and seq == cut:
                    # 模拟上游中途断流：不写完成标记，连接就此结束
                    print(f"[replica {REPLICA_ID}] stream req {rid} 在段 {seq}/{segments} 处断流",
                          flush=True)
                    return
            completed = True
            yield (json.dumps({"done": True, "replica": REPLICA_ID, "request_id": rid,
                               "segments": segments, "ts": time.time()},
                              ensure_ascii=False) + "\n").encode()
        finally:
            # 含客户端/网关中途断开（生成器被取消）的情况
            stream_stats["in_flight"] -= 1
            stream_stats["completed" if completed else "failed"] += 1

    response = StreamingResponse(body(), media_type="application/x-ndjson")
    # 明确禁止中间层缓存；网关同样做到收一段转一段
    response.headers["Cache-Control"] = "no-store"
    response.headers["X-Accel-Buffering"] = "no"
    response.headers["X-Replica"] = REPLICA_ID
    return response


@app.get("/healthz")
async def healthz():
    if healthy:
        return {"replica": REPLICA_ID, "healthy": True}
    return JSONResponse({"replica": REPLICA_ID, "healthy": False}, status_code=503)


@app.post("/control/health")
async def set_health(healthy: bool):
    globals()["healthy"] = healthy
    return {"replica": REPLICA_ID, "healthy": healthy}


@app.post("/control/delay")
async def set_delay(delay_ms: int):
    globals()["default_delay_ms"] = delay_ms
    return {"replica": REPLICA_ID, "default_delay_ms": delay_ms}


@app.get("/state")
async def get_state():
    return {
        "replica": REPLICA_ID,
        "healthy": healthy,
        "default_delay_ms": default_delay_ms,
        "in_flight": in_flight,
        "received": received,
        "served": served,
        "received_ids": list(received_ids),
        # 流式接口单独观测：网关只有在读到完成标记后才计完成，
        # 半份流（无完成标记）计失败，因此这三个数可与网关对账。
        "streams": dict(stream_stats),
    }
