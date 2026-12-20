#!/usr/bin/env python3
# Created: 2026-12-21 04:21
"""results/의 두 조건 CSV로 그래프(comparison.png)와 요약표(summary.md)를 만든다."""
import csv
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

RESULTS = Path(__file__).resolve().parent.parent / "results"
CONDITIONS = [("1024kb", "memtable 1 MB", "#257de0"), ("256kb", "memtable 256 KB", "#f47230")]
INK, MUTED, GRID = "#191919", "#666666", "#e7e7e7"
MB = 1024 * 1024


def load(name):
    with (RESULTS / f"memtable_{name}.csv").open() as f:
        rows = list(csv.DictReader(f))
    return {k: [r[k] if k == "compactions_by_level" else float(r[k]) for r in rows] for k in rows[0]}


def plot(data):
    panels = [
        ("SST files (total)", "sst_files", 1),
        ("L0 SST files", "l0_files", 1),
        ("Compactions (cumulative)", "compactions", 1),
        ("L0 size (MB)", "l0_bytes", MB),
        ("L1 size (MB)", "l1_bytes", MB),
        ("Compaction writes (MB, cumulative)", "compact_write_bytes", MB),
    ]
    fig, axes = plt.subplots(2, 3, figsize=(12, 6), sharex=True)
    for ax, (title, column, unit) in zip(axes.flat, panels):
        for name, label, color in CONDITIONS:
            d = data[name]
            ax.plot([t / 60 for t in d["elapsed_sec"]], [v / unit for v in d[column]],
                    color=color, linewidth=2, label=label)
        ax.set_title(title, loc="left", fontsize=11, color=INK)
        ax.set_ylim(bottom=0)
        ax.grid(axis="y", color=GRID, linewidth=0.8)
        ax.set_axisbelow(True)
        ax.tick_params(colors=MUTED, length=0)
        for side in ("top", "right", "left"):
            ax.spines[side].set_visible(False)
        ax.spines["bottom"].set_color(GRID)
    for ax in axes[1]:
        ax.set_xlabel("Elapsed time (min)", color=MUTED)
    handles, labels = axes[0][0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper left", ncol=2, frameon=False, labelcolor=INK)
    fig.tight_layout(rect=(0, 0, 1, 0.94))
    fig.savefig(RESULTS / "comparison.png", dpi=200)


def summarize(data):
    def last(column):
        return [data[name][column][-1] for name, _, _ in CONDITIONS]

    def mb(column):
        return [f"{v / MB:.2f}" for v in last(column)]

    flushed, compacted = last("flush_write_bytes"), last("compact_write_bytes")
    rows = [("누적 온도 쓰기(건)", [f"{v:,.0f}" for v in last("temp_writes")])]
    for label, column in [("flush(회)", "flushes"), ("compaction(회)", "compactions"),
                          ("최종 SST 파일(개)", "sst_files"), ("- L0", "l0_files"),
                          ("- L1", "l1_files"), ("- L2", "l2_files")]:
        rows.append((label, [f"{v:.0f}" for v in last(column)]))
    rows += [
        ("레벨별 compaction", [v or "-" for v in last("compactions_by_level")]),
        ("최종 SST 크기(MB)", mb("sst_bytes")),
        ("flush가 쓴 양(MB)", mb("flush_write_bytes")),
        ("compaction이 읽은 양(MB)", mb("compact_read_bytes")),
        ("compaction이 쓴 양(MB)", mb("compact_write_bytes")),
        ("쓰기 증폭 (flush+compaction)/flush",
         [f"{(f + c) / f:.2f}" if f else "-" for f, c in zip(flushed, compacted)]),
    ]
    lines = ["| 항목 | memtable 1MB | memtable 256KB |", "|---|---|---|"]
    lines += [f"| {label} | {a} | {b} |" for label, (a, b) in rows]
    text = "\n".join(lines) + "\n"
    (RESULTS / "summary.md").write_text(text, encoding="utf-8")
    print(text)


if __name__ == "__main__":
    loaded = {name: load(name) for name, _, _ in CONDITIONS}
    plot(loaded)
    summarize(loaded)
    print(f"저장: {RESULTS / 'comparison.png'}, {RESULTS / 'summary.md'}")
