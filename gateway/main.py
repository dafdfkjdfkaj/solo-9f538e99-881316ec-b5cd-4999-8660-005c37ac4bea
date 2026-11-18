"""流量切换网关（cutover gateway）。

职责：
- 把 /api/* 反向代理到当前活动副本（old 或 new）；
- 健康检查两个副本；新副本未就绪时拒绝切换，旧副本继续接单；
- 切换后新请求只进新副本；旧副本在途请求真正结束前不显示“可停机”；
- 客户端超时/断连不等于上游结束：上游任务被 shield 保护，计数只在上游
  请求真正结束时扣减；
- 宣告完成前新副本失效 -> 自动回滚，旧副本重新接单；
- /api/stream 流式转发：收到一段就写给网页，不缓存整份流；慢客户端回压上游
  （队列有界），客户端断开后只停止向它发送，上游流仍读到结束/失败才释放
  在途；没有完成标记的半份流记为失败；
- 计数恰好一次：受理时在锁内 +1，每个上游任务的 done 回调里 -1（恰好一次）。
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from collections import deque
from contextlib import asynccontextmanager
from urllib.parse import parse_qs

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import FileResponse, JSONResponse, Response, StreamingResponse

OLD_URL = os.environ.get("OLD_URL", "http://127.0.0.1:8001").rstrip("/")
NEW_URL = os.environ.get("NEW_URL", "http://127.0.0.1:8002").rstrip("/")
POLL_INTERVAL = float(os.environ.get("POLL_INTERVAL", "1.0"))
UPSTREAM_TIMEOUT = float(os.environ.get("UPSTREAM_TIMEOUT", "120"))
# 流式转发时网关每个流最多缓存多少块：有界队列 -> 慢客户端只会回压上游，
# 不会让网关把整份流攒在内存里。
STREAM_QUEUE_MAX = max(1, int(os.environ.get("STREAM_QUEUE_MAX", "8")))
REPLICAS = {"old": OLD_URL, "new": NEW_URL}
STATIC_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")

logging.basicConfig(level=logging.INFO, format="%(asctime)s [gateway] %(levelname)s %(message)s")
log = logging.getLogger("gateway")


def ts() -> str:
    return time.strftime("%H:%M:%S") + f".{int((time.time() % 1) * 1000):03d}"


class CutoverState:
    """全部字段只在事件循环线程内访问。

    不变式（恰好一次计数）：
    - 受理：在 lock 内读取 active 并 in_flight[active] += 1，同时创建上游任务，
      中间无任何 await，切换/回滚不可能插进来 -> 每个请求只被计到恰好一个副本；
    - 完成：每个受理的请求对应恰好一个上游任务，其 done 回调恰好执行一次，
      且只在上游真正结束（拿到响应/出错/任务被取消）时执行 -> 不漏计不重计；
    - 客户端断连只取消“等待响应”的处理器协程，上游任务被 shield 保护继续运行，
      计数不变，直到上游真正结束。
    """

    def __init__(self) -> None:
        self.lock = asyncio.Lock()
        self.active = "old"                # 当前活动副本：old | new
        self.declared_complete = False     # 是否已宣告完成（宣告后不再回滚）
        self.in_flight = {"old": 0, "new": 0}
        self.health = {"old": None, "new": None}   # None=未知
        self.admitted = {"old": 0, "new": 0}
        self.completed = {"old": 0, "new": 0}
        self.failed = {"old": 0, "new": 0}
        # 流式请求的单列计数（不计入上面的 completed/failed，避免改变原有对账口径）：
        # streams_done = 读到完成标记；streams_failed = 上游错误/半份流（无完成标记）。
        # 在途仍统一记在 in_flight / admitted 里。
        self.streams_done = {"old": 0, "new": 0}
        self.streams_failed = {"old": 0, "new": 0}
        # 正在转发的流：rid -> StreamRelay（结束后移除）。用于观察有界缓冲是否生效。
        self.stream_relays: dict[int, "StreamRelay"] = {}
        self.next_id = 0
        self.generation = 0                # 每次切换/回滚 +1，便于观察
        self.events: deque = deque(maxlen=300)
        self.requests: deque = deque(maxlen=300)


state = CutoverState()
client: httpx.AsyncClient | None = None
# 强引用持有上游任务，防止被 GC（asyncio 对未引用的任务会告警甚至提前回收）
background_tasks: set[asyncio.Task] = set()


def log_event(msg: str) -> None:
    state.events.appendleft({"ts": ts(), "msg": msg})
    log.info(msg)


class StreamRelay:
    """一条上游流与一个浏览器消费者之间的有界中继。

    - 上游泵任务独立于 HTTP 响应协程：浏览器断开只会让消费者摘除（attached=False），
      泵继续把上游流读到结束/失败，之后才由 done 回调释放在途计数；
    - chunks 是有界缓冲：消费者慢 -> 泵暂停读取上游（回压），不会把整份流攒进内存；
      消费者已摘除 -> 后续数据直接丢弃，也不缓存。
    所有字段只在事件循环线程内访问，无需加锁（“检查 + clear + await”之间没有 await，
    不会有丢唤醒）。
    """

    def __init__(self, url: str, rid: int, rec: dict) -> None:
        self.url = url
        self.rid = rid
        self.rec = rec
        self.chunks: deque[bytes] = deque()
        self.max_chunks = STREAM_QUEUE_MAX
        self.attached = True          # 有消费者（HTTP 响应正在往外写）
        self.finished = False         # 上游泵已经结束
        self.ok = False               # 读到完成标记
        self.error: str | None = None
        self.status_code = 502
        self.media_type = "application/x-ndjson"
        self.error_body = b""
        self.segments_out = 0
        self.saw_done = False
        self.started = asyncio.Event()
        self.changed = asyncio.Event()

    # ---- 消费者侧 ----

    async def next_chunk(self) -> bytes | None:
        while True:
            if self.chunks:
                chunk = self.chunks.popleft()
                self.changed.set()          # 唤醒等待空位的上游泵
                return chunk
            if self.finished:
                return None
            self.changed.clear()
            # clear 与上面的检查之间没有 await，event 不会丢唤醒
            await self.changed.wait()

    def detach(self) -> None:
        """浏览器已断开：停止向它发送；上游泵继续读到结束/失败。"""
        if not self.attached:
            return
        self.attached = False
        self.chunks.clear()
        self.changed.set()

    # ---- 上游泵 ----

    async def _emit(self, chunk: bytes) -> None:
        if not self.attached:
            return
        while self.attached and len(self.chunks) >= self.max_chunks:
            self.changed.clear()
            await self.changed.wait()
        if self.attached:
            self.chunks.append(chunk)
            self.changed.set()

    def _inspect(self, chunk: bytes, buf: bytearray) -> None:
        """逐行检查 NDJSON：数段号、找完成标记。只保留未成行的残余，不缓存全流。"""
        buf.extend(chunk)
        while True:
            idx = buf.find(b"\n")
            if idx < 0:
                break
            line = bytes(buf[:idx])
            del buf[:idx + 1]
            if not line.strip():
                continue
            try:
                obj = json.loads(line)
            except ValueError:
                continue
            if not isinstance(obj, dict):
                continue
            if "seq" in obj:
                try:
                    self.segments_out = max(self.segments_out, int(obj["seq"]))
                except (TypeError, ValueError):
                    pass
            if obj.get("done") is True:
                self.saw_done = True
        if len(buf) > 1_000_000:            # 上游没有换行的异常大行，避免无限增长
            buf.clear()

    async def pump(self) -> None:
        buf = bytearray()
        try:
            async with client.stream(
                "GET", self.url,
                headers={"X-Request-Id": str(self.rid), "Accept": "application/x-ndjson"},
                timeout=UPSTREAM_TIMEOUT,
            ) as r:
                self.status_code = r.status_code
                self.media_type = r.headers.get("content-type", "application/x-ndjson")
                self.started.set()
                if r.status_code != 200:
                    self.error_body = await r.aread()
                    self.error = f"upstream HTTP {r.status_code}"
                    return
                async for chunk in r.aiter_raw():
                    if not chunk:
                        continue
                    self._inspect(chunk, buf)
                    await self._emit(chunk)          # 收到一段就转发一段
                # 上游正常结束：必须有完成标记，否则就是半份流
            if self.saw_done:
                self.ok = True
            else:
                self.error = f"半份流：上游结束但没有完成标记（收到 {self.segments_out} 段）"
        except asyncio.CancelledError:
            self.error = "上游流被取消"
            raise
        except Exception as exc:
            self.error = f"{type(exc).__name__}: {exc}"
        finally:
            self.started.set()                       # 连接失败也要唤醒处理器
            self.finished = True
            self.rec["segments_out"] = self.segments_out
            self.changed.set()


class RelayResponse(StreamingResponse):
    """流式响应：无论正常发完、浏览器断开还是被服务器取消，都执行一次 on_close。"""

    def __init__(self, content, *, on_close, **kwargs) -> None:
        super().__init__(content, **kwargs)
        self._on_close = on_close

    async def __call__(self, scope, receive, send) -> None:
        try:
            await super().__call__(scope, receive, send)
        finally:
            self._on_close()


async def check_health(name: str) -> bool:
    try:
        r = await client.get(REPLICAS[name] + "/healthz", timeout=2.0)
        return r.status_code == 200
    except Exception:
        return False


async def health_poller() -> None:
    """周期健康检查；发现 new 在宣告完成前失效 -> 自动回滚到 old。"""
    await asyncio.sleep(0.2)
    while True:
        results = {name: await check_health(name) for name in ("old", "new")}
        async with state.lock:
            for name, ok in results.items():
                prev = state.health[name]
                state.health[name] = ok
                if prev != ok:
                    log_event(f"副本 {name} 健康状态 -> {'健康' if ok else '失效'}")
            if state.active == "new" and not state.declared_complete and results["new"] is False:
                state.active = "old"
                state.generation += 1
                log_event("自动回滚：新副本在宣告完成前失效，流量切回旧副本，旧副本重新接单")
        await asyncio.sleep(POLL_INTERVAL)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global client
    client = httpx.AsyncClient()
    poller = asyncio.create_task(health_poller())
    log_event(f"网关启动：活动副本=old (old={OLD_URL}, new={NEW_URL})")
    yield
    poller.cancel()
    await client.aclose()


app = FastAPI(title="cutover-gateway", lifespan=lifespan)


# ---------------------------------------------------------------- 反向代理

def requested_segments(query: str) -> int | None:
    try:
        return int(parse_qs(query).get("segments", ["10"])[0])
    except (TypeError, ValueError):
        return None


@app.get("/api/stream")
async def stream_proxy(request: Request):
    """流式转发：上游每来一段就写给浏览器一段，不缓存整份流。

    - 受理与 /api/* 相同：锁内选定副本、admitted/in_flight +1、创建上游泵任务；
    - 上游泵独立任务：浏览器断开只摘除消费者，上游流仍读到结束/失败才释放在途；
    - 结束判定：读到 {"done": true} 才算完成；上游结束却没有完成标记 = 半份流 = 失败。
    """
    query = request.url.query
    async with state.lock:
        target = state.active
        state.next_id += 1
        rid = state.next_id
        state.in_flight[target] += 1
        state.admitted[target] += 1
        rec = {
            "id": rid, "ts": ts(), "replica": target, "path": "/api/stream",
            "status": "in-flight", "http_status": None, "latency_ms": None,
            "client_gone": False, "gen": state.generation,
            "kind": "stream", "segments": requested_segments(query), "segments_out": None,
            "error": None,
        }
        state.requests.appendleft(rec)
        url = f"{REPLICAS[target]}/api/stream"
        if query:
            url += "?" + query
        relay = StreamRelay(url, rid, rec)
        state.stream_relays[rid] = relay
        pump_task = asyncio.create_task(relay.pump(), name=f"stream-{rid}")
        background_tasks.add(pump_task)
        t0 = time.monotonic()

        def on_pump_done(t: asyncio.Task) -> None:
            # 恰好一次：与 unary 相同的计数关系 admitted = completed + failed + in_flight
            state.stream_relays.pop(rid, None)
            state.in_flight[target] -= 1
            rec["latency_ms"] = round((time.monotonic() - t0) * 1000, 1)
            rec["segments_out"] = relay.segments_out
            if t.cancelled():
                rec["status"] = "cancelled"
                rec["error"] = "上游泵被取消"
                state.failed[target] += 1
                state.streams_failed[target] += 1
            elif t.exception() is not None:
                rec["status"] = "upstream-error"
                rec["error"] = f"{type(t.exception()).__name__}: {t.exception()}"
                state.failed[target] += 1
                state.streams_failed[target] += 1
            elif relay.ok:
                rec["status"] = "done"
                rec["http_status"] = relay.status_code
                state.completed[target] += 1
                state.streams_done[target] += 1
            else:
                # 半份流：上游结束（或断流）却没有完成标记 -> 必须记失败
                rec["status"] = "stream-incomplete"
                rec["http_status"] = relay.status_code
                rec["error"] = relay.error or "上游结束但缺少完成标记"
                state.failed[target] += 1
                state.streams_failed[target] += 1
            log_event(f"流 #{rid}（{target}）结束：{rec['status']}，已转发 {relay.segments_out} 段"
                      + (f"（{rec['error']}）" if rec.get("error") else ""))

        pump_task.add_done_callback(on_pump_done)
        pump_task.add_done_callback(background_tasks.discard)

    # 等上游响应头：连不上/非 200 时按普通错误返回，不进流式响应
    try:
        await relay.started.wait()
    except asyncio.CancelledError:
        # 还没开始转发就断开了：摘除消费者，上游泵继续读到结束/失败
        relay.detach()
        rec["client_gone"] = True
        log_event(f"流 #{rid} 浏览器在响应开始前断开；上游流继续读到结束/失败后才释放在途")
        raise
    if relay.status_code != 200:
        return Response(content=relay.error_body or b"", status_code=relay.status_code,
                        media_type=relay.media_type.split(";")[0])
    # 上游提前断流时仍按 200 把已有内容发给浏览器，但结尾没有完成标记，
    # 浏览器据此判为失败；网关在 done 回调里同样记 stream-incomplete。

    headers = {
        "Cache-Control": "no-store",
        "X-Accel-Buffering": "no",
        "X-Request-Id": str(rid),
        "X-Replica": target,
    }

    def consumer_gone() -> None:
        """HTTP 响应彻底结束（正常发完 / 被取消）。"""
        if relay.finished:
            return
        relay.detach()          # 幂等：停止再往这个浏览器发送
        if not rec["client_gone"]:
            rec["client_gone"] = True
            log_event(f"流 #{rid} 浏览器断开；上游流继续读到结束/失败后才释放在途")

    async def body():
        try:
            while True:
                chunk = await relay.next_chunk()
                if chunk is None:
                    break
                yield chunk
        finally:
            consumer_gone()

    return RelayResponse(body(), on_close=consumer_gone, media_type="application/x-ndjson",
                         headers=headers)


@app.api_route("/api/{path:path}", methods=["GET", "POST", "PUT", "DELETE", "PATCH"])
async def proxy(path: str, request: Request):
    body = await request.body()

    # ---- 受理（恰好一次）：锁内选定副本、计数 +1、创建上游任务，中间无 await ----
    async with state.lock:
        target = state.active
        state.next_id += 1
        rid = state.next_id
        state.in_flight[target] += 1
        state.admitted[target] += 1
        rec = {
            "id": rid, "ts": ts(), "replica": target, "path": f"/api/{path}",
            "status": "in-flight", "http_status": None, "latency_ms": None,
            "client_gone": False, "gen": state.generation,
            "kind": "unary", "segments": None, "segments_out": None, "error": None,
        }
        state.requests.appendleft(rec)

        url = f"{REPLICAS[target]}/api/{path}"
        if request.url.query:
            url += "?" + request.url.query

        async def call_upstream():
            r = await client.request(
                request.method, url, content=body,
                headers={"X-Request-Id": str(rid)}, timeout=UPSTREAM_TIMEOUT,
            )
            return r.status_code, r.content, r.headers.get("content-type", "application/json")

        t0 = time.monotonic()

        def done_callback(t: asyncio.Task) -> None:
            # 每个任务恰好执行一次；只在事件循环内同步执行，天然原子。
            # 计数只在上游这次调用真正结束时发生（拿到响应/出错/任务被取消）。
            state.in_flight[target] -= 1
            rec["latency_ms"] = round((time.monotonic() - t0) * 1000, 1)
            if t.cancelled():
                rec["status"] = "cancelled"
                state.failed[target] += 1
                return
            exc = t.exception()
            if exc is not None:
                rec["status"] = "upstream-error"
                rec["error"] = f"{type(exc).__name__}: {exc}"
                state.failed[target] += 1
                return
            code, _, _ = t.result()
            rec["status"] = "done"
            rec["http_status"] = code
            state.completed[target] += 1

        task = asyncio.create_task(call_upstream(), name=f"req-{rid}")
        background_tasks.add(task)
        task.add_done_callback(done_callback)
        task.add_done_callback(background_tasks.discard)

    # ---- 等待上游；客户端断连时上游任务继续运行（shield），计数不受影响 ----
    try:
        status_code, content, ctype = await asyncio.shield(task)
    except asyncio.CancelledError:
        rec["client_gone"] = True
        log_event(f"请求 #{rid} 客户端断连/超时；其在 {target} 上的上游请求继续执行直至真正结束")
        raise
    except Exception as exc:  # 上游连接失败等
        return JSONResponse(
            {"error": f"upstream '{target}' unavailable", "detail": str(exc), "request_id": rid},
            status_code=502,
        )
    return Response(content=content, status_code=status_code, media_type=ctype.split(";")[0])


# ---------------------------------------------------------------- 运维操作

@app.post("/ops/switch")
async def switch_to_new():
    """发起切换。新副本未就绪 -> 拒绝，旧副本继续接单。"""
    ok = await check_health("new")   # 切换前实时探活，不依赖周期任务
    async with state.lock:
        state.health["new"] = ok
        if not ok:
            log_event("切换被拒绝：新副本未就绪，旧副本继续接单")
            return JSONResponse({"ok": False, "reason": "新副本未就绪，已拒绝切换，旧副本继续接单"}, status_code=409)
        if state.active == "new":
            return {"ok": True, "msg": "已在新副本上"}
        if state.declared_complete:
            return JSONResponse({"ok": False, "reason": "已宣告完成，无需再切换"}, status_code=409)
        state.active = "new"
        state.generation += 1
        log_event("切换：新请求只进新副本（旧副本在途请求继续排水）")
        return {"ok": True, "msg": "已切换到新副本"}


@app.post("/ops/rollback")
async def rollback_manual():
    """手动回滚（仅宣告完成前可用）。"""
    async with state.lock:
        if state.active == "old":
            return JSONResponse({"ok": False, "reason": "当前就在旧副本上"}, status_code=409)
        if state.declared_complete:
            return JSONResponse({"ok": False, "reason": "已宣告完成，回滚已禁用"}, status_code=409)
        state.active = "old"
        state.generation += 1
        log_event("手动回滚：流量切回旧副本")
        return {"ok": True, "msg": "已回滚到旧副本"}


@app.post("/ops/declare-complete")
async def declare_complete():
    """宣告完成：此后禁用回滚。旧副本可停机仍需等在途清零。"""
    ok = await check_health("new")
    async with state.lock:
        state.health["new"] = ok
        if state.active != "new":
            return JSONResponse({"ok": False, "reason": "尚未切换到新副本"}, status_code=409)
        if not ok:
            log_event("宣告完成被拒绝：新副本当前失效")
            return JSONResponse({"ok": False, "reason": "新副本当前失效，不能宣告完成"}, status_code=409)
        if state.declared_complete:
            return {"ok": True, "msg": "已宣告过完成"}
        state.declared_complete = True
        log_event("宣告完成：切换定案，回滚禁用；旧副本在途清零后即可停机")
        return {"ok": True, "msg": "已宣告完成"}


@app.post("/ops/reset")
async def reset_demo():
    """演示用：在无在途请求时复位到初始状态（活动=old，未宣告）。"""
    async with state.lock:
        if state.in_flight["old"] or state.in_flight["new"]:
            return JSONResponse({"ok": False, "reason": "仍有在途请求，不能复位"}, status_code=409)
        state.active = "old"
        state.declared_complete = False
        state.generation += 1
        state.events.clear()      # 复位给演示一个干净的日志视图；计数器保持累计
        state.requests.clear()
        log_event("复位：回到初始状态（活动副本=old）")
        return {"ok": True}


@app.get("/ops/status")
async def get_status():
    async with state.lock:
        old_drained = state.in_flight["old"] == 0
        return {
            "active": state.active,
            "declared_complete": state.declared_complete,
            "in_flight": dict(state.in_flight),
            "health": dict(state.health),
            "admitted": dict(state.admitted),
            "completed": dict(state.completed),
            "failed": dict(state.failed),
            # 流式请求的单列口径（其完成/失败已包含在 completed/failed 中）
            "streams": {
                "done": dict(state.streams_done),
                "failed": dict(state.streams_failed),
            },
            # 正在转发的流（有界缓冲，buffered 不会超过 STREAM_QUEUE_MAX）
            "active_streams": [
                {"id": rid, "replica": relay.rec["replica"], "attached": relay.attached,
                 "finished": relay.finished, "buffered": len(relay.chunks),
                 "segments_out": relay.segments_out}
                for rid, relay in list(state.stream_relays.items())
            ],
            "old_drained": old_drained,
            # 可停机 = 已宣告完成（不会再回滚，旧副本不再需要兜底）且旧副本在途真正清零
            "safe_to_stop_old": state.declared_complete and old_drained,
            "generation": state.generation,
            "replicas": dict(REPLICAS),
            "events": list(state.events)[:60],
            "requests": list(state.requests)[:80],
        }


# 通过网关代理副本控制接口（compose 中副本不对外暴露端口）

@app.post("/ops/replica/{name}/health")
async def set_replica_health(name: str, healthy: bool):
    if name not in REPLICAS:
        return JSONResponse({"ok": False, "reason": "unknown replica"}, status_code=404)
    try:
        r = await client.post(f"{REPLICAS[name]}/control/health?healthy={str(healthy).lower()}", timeout=3.0)
        return JSONResponse(r.json(), status_code=r.status_code)
    except Exception as exc:
        return JSONResponse({"ok": False, "reason": f"replica unreachable: {exc}"}, status_code=502)


@app.post("/ops/replica/{name}/delay")
async def set_replica_delay(name: str, delay_ms: int):
    if name not in REPLICAS:
        return JSONResponse({"ok": False, "reason": "unknown replica"}, status_code=404)
    try:
        r = await client.post(f"{REPLICAS[name]}/control/delay?delay_ms={delay_ms}", timeout=3.0)
        return JSONResponse(r.json(), status_code=r.status_code)
    except Exception as exc:
        return JSONResponse({"ok": False, "reason": f"replica unreachable: {exc}"}, status_code=502)


@app.get("/ops/replica/{name}/state")
async def replica_state(name: str):
    if name not in REPLICAS:
        return JSONResponse({"ok": False, "reason": "unknown replica"}, status_code=404)
    try:
        r = await client.get(f"{REPLICAS[name]}/state", timeout=3.0)
        return JSONResponse(r.json(), status_code=r.status_code)
    except Exception as exc:
        return JSONResponse({"ok": False, "reason": f"replica unreachable: {exc}"}, status_code=502)


@app.get("/", include_in_schema=False)
async def index():
    return FileResponse(os.path.join(STATIC_DIR, "index.html"))
