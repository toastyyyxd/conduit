#!/usr/bin/env python3
"""Render the checked-in benchmark results as PNG graphs."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Callable

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

ROOT = Path(__file__).resolve().parent
RESULTS = json.loads((ROOT / "results.json").read_text(encoding="utf-8"))
OUTPUT = ROOT / "graphs"

COLORS = {
    "Conduit unordered": "#2563eb",
    "Conduit fifo": "#0f766e",
    "rigtorp SPSCQueue": "#7c3aed",
    "rigtorp MPMCQueue": "#7c3aed",
    "moodycamel ConcurrentQueue": "#d97706",
    "boost lockfree queue": "#64748b",
    "boost lockfree spsc_queue": "#64748b",
}


def save(fig: plt.Figure, name: str) -> None:
    OUTPUT.mkdir(parents=True, exist_ok=True)
    path = OUTPUT / f"{name}.png"
    fig.savefig(path, dpi=180, bbox_inches="tight", facecolor="white")
    plt.close(fig)
    print(path.relative_to(ROOT.parent))


def label_bars(ax: plt.Axes, bars: Any, fmt: Callable[[float], str], horizontal: bool = False) -> None:
    for bar in bars:
        value = float(bar.get_width() if horizontal else bar.get_height())
        if horizontal:
            ax.annotate(
                fmt(value),
                (bar.get_width(), bar.get_y() + bar.get_height() / 2),
                xytext=(4, 0),
                textcoords="offset points",
                va="center",
                fontsize=8,
            )
        else:
            ax.annotate(
                fmt(value),
                (bar.get_x() + bar.get_width() / 2, bar.get_height()),
                xytext=(0, 3),
                textcoords="offset points",
                ha="center",
                va="bottom",
                fontsize=8,
            )


def horizontal_bars(ax: plt.Axes, rows: list[dict[str, Any]], key: str = "million_items_per_second") -> None:
    labels = [row["queue"] for row in rows]
    values = [row[key] for row in rows]
    bars = ax.barh(labels, values, color=[COLORS[row["queue"]] for row in rows], height=0.66)
    ax.invert_yaxis()
    ax.margins(x=0.16)
    ax.grid(axis="x")
    label_bars(ax, bars, lambda value: f"{value:,.1f}", horizontal=True)


def grouped_bars(
    ax: plt.Axes,
    groups: list[str],
    series: list[str],
    values: dict[tuple[str, str], float],
    colors: dict[str, str],
    fmt: Callable[[float], str],
) -> None:
    x = np.arange(len(groups), dtype=float)
    width = 0.8 / len(series)
    for index, name in enumerate(series):
        positions = x - 0.4 + width * (index + 0.5)
        heights = [values[group, name] for group in groups]
        bars = ax.bar(positions, heights, width=width, label=name, color=colors[name])
        label_bars(ax, bars, fmt)
    ax.set_xticks(x, groups)
    ax.margins(y=0.18)
    ax.grid(axis="y")


def plot_single_item() -> None:
    rows = RESULTS["single_item"]
    workloads = list(dict.fromkeys(row["workload"] for row in rows))
    fig, axes = plt.subplots(2, 2, figsize=(15, 10), sharex=True)
    for ax, workload in zip(axes.flat, workloads):
        horizontal_bars(ax, [row for row in rows if row["workload"] == workload])
        ax.set_title(workload)
    fig.supxlabel("Million items per second. Higher is better.", y=0.045)
    fig.suptitle("Single-item throughput", fontsize=18, fontweight="bold")
    fig.text(
        0.5,
        0.01,
        "Conduit FIFO and unordered use ticket order. Compare the guarantee classes in the results table.",
        ha="center",
        fontsize=9,
        color="#475569",
    )
    fig.tight_layout(rect=(0, 0.065, 1, 0.96), h_pad=3.0, w_pad=4.0)
    save(fig, "single-item-throughput")


def plot_bulk() -> None:
    rows = RESULTS["bulk"]
    groups = [f"Batch {batch}" for batch in sorted({row["batch"] for row in rows})]
    series = [row["queue"] for row in rows if row["batch"] == rows[0]["batch"]]
    values = {(f"Batch {row['batch']}", row["queue"]): row["million_items_per_second"] for row in rows}
    fig, ax = plt.subplots(figsize=(10, 5.5))
    grouped_bars(ax, groups, series, values, COLORS, lambda value: f"{value:,.0f}")
    ax.set_ylabel("Million items per second")
    ax.set_title("Bulk throughput on 2P2C", fontsize=17, fontweight="bold")
    ax.legend(frameon=False)
    fig.text(
        0.5,
        0.01,
        "Conduit FIFO uses ticket order. moodycamel preserves per-producer order only.",
        ha="center",
        fontsize=9,
        color="#475569",
    )
    fig.tight_layout(rect=(0, 0.05, 1, 1))
    save(fig, "bulk-throughput")


def plot_contention() -> None:
    rows = RESULTS["contention"]
    groups = list(dict.fromkeys(row["workload"] for row in rows))
    series = ["fifo", "unordered"]
    colors = {"fifo": COLORS["Conduit fifo"], "unordered": COLORS["Conduit unordered"]}
    throughput = {(row["workload"], row["mode"]): row["million_items_per_second"] for row in rows}
    retries = {(row["workload"], row["mode"]): row["external_retries_per_item"] for row in rows}
    fig, axes = plt.subplots(1, 2, figsize=(14, 6))
    grouped_bars(axes[0], groups, series, throughput, colors, lambda value: f"{value:.1f}")
    grouped_bars(axes[1], groups, series, retries, colors, lambda value: f"{value:.2f}")
    axes[0].set_title("Throughput")
    axes[0].set_ylabel("Million items per second")
    axes[1].set_title("Caller-visible retries")
    axes[1].set_ylabel("External retries per item")
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, frameon=False, loc="upper right", bbox_to_anchor=(0.98, 0.97))
    fig.suptitle("Maximum contention on a 16-slot MPMC ring", fontsize=17, fontweight="bold")
    fig.text(0.5, 0.01, "Batch 1. 8P8C uses SMT siblings. Other topologies use physical cores.", ha="center", fontsize=9, color="#475569")
    fig.tight_layout(rect=(0, 0.05, 1, 0.93), w_pad=3.0)
    save(fig, "maximum-contention")


def plot_priority() -> None:
    rows = {row["mode"]: row for row in RESULTS["priority"]}
    metrics = [
        ("Total throughput", "million_items_per_second", "Million items/s", lambda value: f"{value:.1f}"),
        ("Designated producer's share", "designated_share", "Percent of total items", lambda value: f"{value:.1f}%"),
        ("Designated producer's retries", "designated_external_retries_per_item", "External retries per own item", lambda value: f"{value:.2f}"),
    ]
    fig, axes = plt.subplots(1, 3, figsize=(14, 5.2))
    for ax, (title, key, ylabel, fmt) in zip(axes, metrics):
        values = {
            (title, "Normal exact"): rows["exact"][key],
            (title, "Priority wait"): rows["priority"][key],
        }
        series = ["Normal exact", "Priority wait"]
        colors = ["#64748b", COLORS["Conduit unordered"]]
        bars = ax.bar([0, 1], [values[title, name] for name in series], color=colors, width=0.65)
        ax.set_xticks([0, 1], ["Exact", "Priority wait"])
        ax.set_title(title)
        ax.set_ylabel(ylabel)
        ax.margins(y=0.18)
        ax.grid(axis="y")
        label_bars(ax, bars, fmt)
    fig.suptitle("Priority admission with four producers and a full ring", fontsize=17, fontweight="bold")
    fig.text(
        0.5,
        0.01,
        "Only producer 0 changes. Priority waits internally after reserving; ordinary exact push retries in the caller.",
        ha="center",
        fontsize=9,
        color="#475569",
    )
    fig.tight_layout(rect=(0, 0.06, 1, 0.92), w_pad=3.5)
    save(fig, "priority-admission")


def plot_latency() -> None:
    rows = RESULTS["latency"]
    groups = ["p50", "p90", "p99"]
    series = list(dict.fromkeys(row["queue"] for row in rows))
    values = {(row["percentile"], row["queue"]): row["microseconds"] for row in rows}
    fig, ax = plt.subplots(figsize=(12, 6))
    grouped_bars(ax, groups, series, values, COLORS, lambda value: f"{value:.3f}")
    ax.set_ylabel("Round-trip latency in microseconds")
    ax.set_title("SPSC ping-pong handoff latency", fontsize=17, fontweight="bold")
    ax.legend(frameon=False, fontsize=8, ncol=2)
    fig.text(0.5, 0.01, "Two rings and one item in flight. Lower is better.", ha="center", fontsize=9, color="#475569")
    fig.tight_layout(rect=(0, 0.05, 1, 1))
    save(fig, "handoff-latency")


def main() -> None:
    plt.rcParams.update(
        {
            "axes.axisbelow": True,
            "axes.edgecolor": "#cbd5e1",
            "axes.titleweight": "bold",
            "figure.facecolor": "white",
            "font.family": "DejaVu Sans",
            "font.size": 10,
            "grid.color": "#e2e8f0",
            "grid.linewidth": 0.8,
        }
    )
    plot_single_item()
    plot_bulk()
    plot_contention()
    plot_priority()
    plot_latency()


if __name__ == "__main__":
    main()
