#!/usr/bin/env python3
# Created: 2026-12-21 04:21
"""조건 하나를 끝까지 실행한다: DB 비우기 -> 컨테이너 시작 -> 측정값 CSV 기록 -> 종료.

주의: data/의 기존 RocksDB 데이터를 지운다.

전송 주기는 1초로 고정하고, RocksDB memtable 크기(KB)를 바꿔 비교한다.

예) python3 scripts/run_experiment.py 1024
    python3 scripts/run_experiment.py 256
"""
import argparse
import csv
import json
import os
import subprocess
import time
import urllib.request
from pathlib import Path

SRC = Path(__file__).resolve().parent.parent
MONITOR = "http://127.0.0.1:8080"
RACKS = [f"http://127.0.0.1:{port}" for port in range(8081, 8085)]
LEVELS = 4  # CSV에 기록할 레벨 수 (L0~L3)


def request_json(url, body=None, tries=3):
    """VM이 바쁠 때 응답이 늦을 수 있으므로 넉넉히 기다리고, 실패하면 다시 시도한다."""
    data = json.dumps(body).encode() if body is not None else None
    for attempt in range(1, tries + 1):
        request = urllib.request.Request(url, data, {"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(request, timeout=60) as response:
                return json.load(response)
        except OSError as e:
            if attempt == tries:
                raise
            print(f"   (응답 지연, 다시 시도 {attempt}/{tries - 1}: {e})", flush=True)
            time.sleep(5)


def wait_until_ready(warmup):
    """컨테이너가 뜬 직후에는 JVM 시작으로 VM이 바쁘므로, monitor가 응답하고 쓰기가 들어온 뒤 안정화 시간을 둔다."""
    deadline = time.monotonic() + 300
    while True:
        try:
            if request_json(MONITOR + "/stats", tries=1)["tempWrites"] > 0:
                break
        except OSError:
            pass
        if time.monotonic() > deadline:
            raise SystemExit("monitor가 5분 안에 준비되지 않았다")
        time.sleep(2)
    print(f"-- 준비 완료, {warmup}초 안정화 후 측정 시작", flush=True)
    time.sleep(warmup)


def compose(*args, memtable):
    env = {**os.environ, "MEMTABLE_KB": str(memtable)}
    subprocess.run(["docker", "compose", *args], cwd=SRC, env=env, check=True)


def flatten(elapsed, s):
    row = {
        "elapsed_sec": round(elapsed, 1),
        "temp_writes": s["tempWrites"],
        "alert_writes": s["alertWrites"],
        "sst_files": s["sstFiles"],
        "sst_bytes": s["sstBytes"],
    }
    for level in s["levels"][:LEVELS]:
        row[f"l{level['level']}_files"] = level["files"]
        row[f"l{level['level']}_bytes"] = level["bytes"]
    row.update({
        "flushes": s["flushes"],
        "compactions": s["compactions"],
        "compactions_by_level": ";".join(f"{k}:{v}" for k, v in s["compactionsByLevel"].items()),
        "flush_write_bytes": s["flushWriteBytes"],
        "compact_read_bytes": s["compactReadBytes"],
        "compact_write_bytes": s["compactWriteBytes"],
        "db_dir_bytes": s["dbDirBytes"],
    })
    return row


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("memtable", type=int, help="memtable 크기(KB): 1024 또는 256")
    parser.add_argument("--duration", type=int, default=600, help="실험 시간(초)")
    parser.add_argument("--sample", type=int, default=10, help="측정 간격(초)")
    parser.add_argument("--assign-at", type=int, default=60, help="태스크를 배정할 시각(초)")
    parser.add_argument("--task-sec", type=int, default=300, help="태스크 지속 시간(초)")
    parser.add_argument("--warmup", type=int, default=20, help="측정 전 안정화 시간(초)")
    a = parser.parse_args()
    results = SRC / "results"
    results.mkdir(exist_ok=True)

    print(f"== memtable {a.memtable}KB, {a.duration}초 실험 ==", flush=True)
    compose("down", memtable=a.memtable)
    # 파일 주인이 컨테이너의 root이므로 컨테이너 안에서 지운다
    compose("run", "--rm", "--no-deps", "--entrypoint", "find", "monitor",
            "/data", "-mindepth", "1", "-delete", memtable=a.memtable)
    compose("up", "-d", "--wait", memtable=a.memtable)
    wait_until_ready(a.warmup)

    path = results / f"memtable_{a.memtable}kb.csv"
    start = time.monotonic()
    assigned = False
    rows = []
    with path.open("w", newline="") as f:
        for at in range(0, a.duration + 1, a.sample):
            while True:
                if not assigned and time.monotonic() - start >= a.assign_at:
                    for rack in RACKS:
                        for pc in ("PC01", "PC02", "PC03"):
                            request_json(rack + "/tasks", {"pc": pc, "count": 2, "durationSec": a.task_sec})
                    assigned = True
                    print(f"-- 랙마다 PC01~PC03에 태스크 2개씩 {a.task_sec}초 배정", flush=True)
                wait = start + at - time.monotonic()
                if wait <= 0:
                    break
                time.sleep(min(wait, 0.5))
            row = flatten(time.monotonic() - start, request_json(MONITOR + "/stats"))
            if not rows:
                writer = csv.DictWriter(f, row.keys(), lineterminator="\n")
                writer.writeheader()
            writer.writerow(row)
            f.flush()
            rows.append(row)
            print(f"{row['elapsed_sec']:>6}s  쓰기 {row['temp_writes']:>7}  SST {row['sst_files']:>3}"
                  f"  (L0 {row['l0_files']}, L1 {row['l1_files']}, L2 {row['l2_files']})"
                  f"  flush {row['flushes']:>3}  compaction {row['compactions']:>3}"
                  f"  경고 {row['alert_writes']}", flush=True)

    alerts = sorted(request_json(MONITOR + "/alerts"), key=lambda r: r["ts"])
    with (results / f"alerts_{a.memtable}kb.csv").open("w", newline="") as f:
        writer = csv.DictWriter(f, ["ts", "type", "rack", "pc", "device", "temp", "tasks"], lineterminator="\n")
        writer.writeheader()
        writer.writerows(alerts)
    statuses = [request_json(rack + "/status") for rack in RACKS]
    retried = sum(s["retried"] for s in statuses)
    dropped = sum(s["dropped"] for s in statuses)
    compose("down", memtable=a.memtable)

    first, last = rows[0], rows[-1]
    rate = (last["temp_writes"] - first["temp_writes"]) / (last["elapsed_sec"] - first["elapsed_sec"])
    starts = sum(r["type"] == "START" for r in alerts)
    print(f"\n초당 쓰기 {rate:.1f}건 (목표 144건), 재전송 {retried}회, 버린 측정값 {dropped}건")
    print(f"경고 START {starts}건, END {len(alerts) - starts}건")
    print(f"저장: {path}")


if __name__ == "__main__":
    main()
