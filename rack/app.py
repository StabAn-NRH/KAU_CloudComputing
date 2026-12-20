# Created: 2026-12-21 07:45
"""rack: 서버 12대의 태스크와 온도를 시뮬레이션하고, 서버마다 요청 1개로 monitor에 온도를 보낸다."""
import asyncio
import logging
import math
import os
import random
import time
from collections import deque
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

RACK_ID = os.environ.get("RACK_ID", "R01")
SERVER_COUNT = int(os.environ.get("SERVER_COUNT", "12"))
INTERVAL_MS = int(os.environ.get("INTERVAL_MS", "1000"))
MONITOR_URL = os.environ.get("MONITOR_URL", "http://monitor:8080")

MAX_TASKS = 10
NOISE = 1.0
# 응답을 기다리는 요청의 상한. monitor가 느려져도 연결과 작업이 끝없이 늘지 않게 한다.
MAX_IN_FLIGHT = SERVER_COUNT * 2

log = logging.getLogger("uvicorn.error")


class Device:
    """장치별 온도 특성 (SPEC 3.1)."""

    def __init__(self, name, idle, per_task, tau, cap):
        self.name = name
        self.idle = idle          # 태스크가 없을 때 온도
        self.per_task = per_task  # 태스크 1개당 최종 상승폭
        self.tau = tau            # 시간상수(초)
        self.cap = cap            # 곡선의 상한

    def target(self, tasks):
        return min(self.idle + tasks * self.per_task, self.cap)

    def step(self, t, tasks, dt):
        """현재 온도 t가 dt초 동안 목표 온도로 다가간 결과 (1차 지수 곡선)."""
        return t + (self.target(tasks) - t) * (1 - math.exp(-dt / self.tau))


DEVICES = (
    Device("cpu", 40, 10, 20, 90),
    Device("gpu", 35, 35, 45, 85),
    Device("mem", 40, 8, 90, 85),
)


class TaskLimitError(Exception):
    """태스크 배정/중지 요청이 개수 조건에 맞지 않을 때."""


def now_ms():
    return time.time_ns() // 1_000_000


class Server:
    """2U 서버 1대: 실행 중인 태스크와 장치 3개의 온도를 가진다."""

    def __init__(self, pc):
        self.pc = pc
        self.curve = [d.idle for d in DEVICES]  # 흔들림이 없는 온도
        self.task_ends = deque()                # 태스크별 종료 시각(ms), 먼저 배정된 순서. None은 중지할 때까지
        self.last = None

    def assign(self, count, duration_sec):
        """전부 배정하거나 하나도 배정하지 않는다."""
        now = now_ms()
        self._remove_expired(now)
        current = len(self.task_ends)
        if count > MAX_TASKS - current:
            raise TaskLimitError(f"{RACK_ID} {self.pc}: 현재 {current}개 실행 중, "
                                 f"{MAX_TASKS - current}개까지 추가 가능 (요청 {count}개)")
        end = None if duration_sec is None else now + duration_sec * 1000
        self.task_ends.extend([end] * count)
        return len(self.task_ends)

    def stop(self, count):
        """먼저 배정된 태스크부터 중지한다. count가 None이면 전부 중지."""
        self._remove_expired(now_ms())
        n = len(self.task_ends) if count is None else count
        if n > len(self.task_ends):
            raise TaskLimitError(f"{RACK_ID} {self.pc}: 현재 {len(self.task_ends)}개만 실행 중 (중지 요청 {n}개)")
        for _ in range(n):
            self.task_ends.popleft()
        return len(self.task_ends)

    def tick(self, now, dt):
        """dt초만큼 온도를 진행시키고, ±1도 흔들림을 더한 측정값을 만든다."""
        self._remove_expired(now)
        tasks = len(self.task_ends)
        reading = {"rack": RACK_ID, "pc": self.pc, "ts": now}
        for i, d in enumerate(DEVICES):
            self.curve[i] = d.step(self.curve[i], tasks, dt)
            reading[d.name] = round(self.curve[i] + random.uniform(-NOISE, NOISE), 2)
        reading["tasks"] = tasks
        self.last = reading
        return reading

    def _remove_expired(self, now):
        self.task_ends = deque(end for end in self.task_ends if end is None or end > now)


class Sender:
    """응답을 기다리지 않고 보낸다. 실패한 측정값은 다시 보내지 않고 개수만 센다."""

    def __init__(self):
        self.client = httpx.AsyncClient(
            base_url=MONITOR_URL,
            timeout=5.0,
            limits=httpx.Limits(max_connections=SERVER_COUNT, max_keepalive_connections=SERVER_COUNT),
        )
        self.in_flight = 0
        self.sent = 0
        self.failed = 0
        self.tasks = set()  # 실행 중인 전송 작업이 중간에 사라지지 않게 참조를 잡아 둔다

    def send(self, reading):
        if self.in_flight >= MAX_IN_FLIGHT:
            self._fail("응답 대기 중인 요청이 상한에 도달해 보내지 않음")
            return
        self.in_flight += 1
        task = asyncio.create_task(self._post(reading))
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)

    async def _post(self, reading):
        try:
            response = await self.client.post("/readings", json=reading)
            if response.is_success:
                self.sent += 1
            else:
                self._fail(f"HTTP {response.status_code}")
        except httpx.HTTPError as e:
            self._fail(repr(e))
        finally:
            self.in_flight -= 1

    def _fail(self, reason):
        if self.failed % 100 == 0:
            log.warning("전송 실패 (누적 %d건): %s", self.failed + 1, reason)
        self.failed += 1


servers = {f"PC{i:02d}": Server(f"PC{i:02d}") for i in range(1, SERVER_COUNT + 1)}
sender = Sender()


async def run_ticks():
    """주기마다 서버 12대를 진행시키고 전송한다. 밀린 주기는 몰아서 보내지 않고 건너뛴다."""
    interval = INTERVAL_MS / 1000
    last = time.monotonic()
    next_at = last + interval
    while True:
        await asyncio.sleep(max(0.0, next_at - time.monotonic()))
        try:
            mono = time.monotonic()
            dt = mono - last  # 실제로 지난 시간을 써서 주기가 밀려도 곡선이 같다
            last = mono
            now = now_ms()
            for server in servers.values():
                sender.send(server.tick(now, dt))
            next_at += interval
            if next_at < mono:
                next_at = mono + interval
        except Exception:
            log.exception("tick 실패")


@asynccontextmanager
async def lifespan(_):
    ticker = asyncio.create_task(run_ticks())
    log.info("%s 시작: 서버 %d대, 전송 주기 %dms", RACK_ID, SERVER_COUNT, INTERVAL_MS)
    yield
    ticker.cancel()
    await sender.client.aclose()


app = FastAPI(lifespan=lifespan)


class AssignRequest(BaseModel):
    pc: str
    count: int = Field(ge=1)
    durationSec: int | None = Field(default=None, ge=1)


def find(pc):
    if pc not in servers:
        raise ValueError(f"없는 서버: {pc}")
    return servers[pc]


@app.post("/tasks")
async def assign(request: AssignRequest):
    tasks = find(request.pc).assign(request.count, request.durationSec)
    return {"rack": RACK_ID, "pc": request.pc, "tasks": tasks}


@app.delete("/tasks")
async def stop(pc: str, count: int | None = Query(default=None, ge=1)):
    """count를 생략하면 전부 중지한다."""
    return {"rack": RACK_ID, "pc": pc, "tasks": find(pc).stop(count)}


@app.get("/status")
async def status():
    readings = [s.last for s in servers.values() if s.last is not None]
    return {"rack": RACK_ID, "intervalMs": INTERVAL_MS, "sent": sender.sent,
            "failed": sender.failed, "servers": readings}


@app.exception_handler(TaskLimitError)
async def limit_error(_: Request, e: TaskLimitError):
    return JSONResponse({"error": str(e)}, status_code=409)


@app.exception_handler(ValueError)
async def bad_request(_: Request, e: ValueError):
    return JSONResponse({"error": str(e)}, status_code=400)


@app.exception_handler(RequestValidationError)
async def invalid_request(_: Request, e: RequestValidationError):
    message = "; ".join(f"{'.'.join(str(p) for p in err['loc'][1:])}: {err['msg']}" for err in e.errors())
    return JSONResponse({"error": f"잘못된 요청: {message}"}, status_code=400)
