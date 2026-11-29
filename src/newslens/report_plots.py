"""Stage 06: figures for the report / defense from the JSON results written by
the pipeline (results/*.json, results/benchmarks/benchmarks.jsonl).

    python -m newslens.report_plots        # -> results/figures/*.png

Pandas/matplotlib are used here only for small final analysis, as the syllabus allows.
"""
from __future__ import annotations

import json

from .config import RESULTS_DIR, results_path

# Validated reference palette (light surface): categorical slots in fixed order.
SERIES = ["#257de0", "#f47230", "#00b894", "#f2a600"]
INK, INK2, GRID, AXIS = "#191919", "#666666", "#e7e7e7", "#c2c2c2"
BLUE_RAMP = "Blues"


def _style():
    import matplotlib as mpl
    mpl.rcParams.update({
        "figure.dpi": 110, "savefig.dpi": 200, "savefig.bbox": "tight",
        "font.size": 10, "axes.titlesize": 11, "axes.titleweight": "bold",
        "axes.edgecolor": AXIS, "axes.labelcolor": INK2, "axes.titlecolor": INK,
        "xtick.color": INK2, "ytick.color": INK2, "text.color": INK,
        "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.8,
        "axes.spines.top": False, "axes.spines.right": False,
        "axes.axisbelow": True, "legend.frameon": False, "lines.linewidth": 2,
    })


def _load(name):
    p = RESULTS_DIR / name
    return json.loads(p.read_text()) if p.exists() else None


def _save(fig, name):
    out = results_path("figures", name)
    fig.savefig(out)
    print(f"  wrote {out}")


def _bar_labels(ax, bars, fmt="{:.2f}", pad: bool = True):
    widths = [b.get_width() for b in bars]
    for b, w in zip(bars, widths):
        ax.text(w, b.get_y() + b.get_height() / 2, " " + fmt.format(w), va="center", color=INK, fontsize=9)
    if pad and widths:
        ax.set_xlim(0, max(widths) * 1.22)   # room for the value labels


def _end_labels(ax, pts, fmt, min_gap):
    """Direct labels at line ends, nudged apart vertically so they never collide."""
    pts = sorted(pts, key=lambda p: p[1])
    placed = []
    for x, y, txt in pts:
        yy = y if not placed or y - placed[-1] >= min_gap else placed[-1] + min_gap
        placed.append(yy)
        ax.annotate(fmt.format(txt) if not isinstance(txt, str) else txt, (x, y), xytext=(x + 0.08, yy),
                    textcoords="data", va="center", fontsize=9, color=INK)


def scaling(plt):
    from .benchmark import summary
    rows = summary()
    if not rows:
        return
    stages = [s for s in ("process", "train", "embed") if any(r["stage"] == s and r["mode"] == "spark-cluster" for r in rows)]
    if not stages:
        return
    # --- time vs executors, one panel per stage (independent y-scales, no dual axes)
    fig, axes = plt.subplots(1, len(stages), figsize=(4.2 * len(stages), 3.4), squeeze=False)
    for ax, stage in zip(axes[0], stages):
        scales = sorted({r["scale"] for r in rows if r["stage"] == stage and r["mode"] == "spark-cluster"})
        ends = []
        for i, k in enumerate(scales):
            pts = sorted((r["executors"], r["median_s"]) for r in rows
                         if r["stage"] == stage and r["scale"] == k and r["mode"] == "spark-cluster")
            xs, ys = zip(*pts)
            ax.plot(xs, ys, marker="o", markersize=7, color=SERIES[i % 4], label=f"x{k}",
                    markeredgecolor="white", markeredgewidth=1.5)
            ends.append((xs[-1], ys[-1], f"x{k}  {ys[-1]:.0f}s"))
        top = max(r["median_s"] for r in rows if r["stage"] == stage and r["mode"] == "spark-cluster")
        _end_labels(ax, ends, "{}", min_gap=top * 0.07)
        ax.set_xlim(0.8, 3.8)
        ax.set_title(f"{stage}: wall-clock time")
        ax.set_xlabel("executors (laptops)")
        ax.set_ylabel("seconds (median)")
        ax.set_xticks([1, 2, 3])
        ax.set_ylim(bottom=0)
        ax.legend(loc="upper right", fontsize=8)
    _save(fig, "scaling_time.png")
    plt.close(fig)

    # --- speed-up at the largest scale of each stage vs ideal
    fig, ax = plt.subplots(figsize=(5.2, 3.6))
    ax.plot([1, 3], [1, 3], ls="--", color=AXIS, lw=1.5, label="ideal (linear)")
    ends = []
    for i, stage in enumerate(stages):
        k = max(r["scale"] for r in rows if r["stage"] == stage and r["mode"] == "spark-cluster")
        pts = sorted((r["executors"], r["speedup_vs_1"]) for r in rows if r["stage"] == stage and r["scale"] == k
                     and r["mode"] == "spark-cluster" and r["speedup_vs_1"])
        if not pts:
            continue
        xs, ys = zip(*pts)
        ax.plot(xs, ys, marker="o", markersize=7, color=SERIES[i], label=f"{stage} (x{k})",
                markeredgecolor="white", markeredgewidth=1.5)
        ends.append((xs[-1], ys[-1], f"{stage} {ys[-1]:.2f}×"))
    _end_labels(ax, ends, "{}", min_gap=0.13)
    ax.set_xlim(0.8, 3.9)
    ax.set_title("Speed-up relative to 1 executor")
    ax.set_xlabel("executors (laptops)")
    ax.set_ylabel("speed-up")
    ax.set_xticks([1, 2, 3])
    ax.legend(fontsize=8, loc="upper left")
    _save(fig, "speedup.png")
    plt.close(fig)

    # --- single-node baselines vs cluster for the processing stage
    scales = sorted({r["scale"] for r in rows if r["stage"] == "process"})
    if scales:
        fig, axes = plt.subplots(len(scales), 1, figsize=(6.2, 2.1 * len(scales)), squeeze=False)
        for ax, k in zip(axes[:, 0], scales):
            sel = [r for r in rows if r["stage"] == "process" and r["scale"] == k]
            sel.sort(key=lambda r: ({"pandas": 0, "spark-local": 1}.get(r["mode"], 2), r["executors"]))
            names = [("pandas (1 core)" if r["mode"] == "pandas" else
                      "Spark local" if r["mode"] == "spark-local" else f"cluster {r['executors']} exec")
                     for r in sel]
            bars = ax.barh(names, [r["median_s"] for r in sel], color=SERIES[0], height=0.6)
            _bar_labels(ax, bars, "{:.0f}s")
            ax.invert_yaxis()
            ax.set_title(f"process x{k}: single-node baselines vs cluster", loc="left")
            ax.set_xlabel("seconds (median)")
            ax.grid(axis="y", visible=False)
        fig.tight_layout()
        _save(fig, "baselines_process.png")
        plt.close(fig)


def classifier(plt):
    import numpy as np
    rep = _load("classifier_latest.json")
    if not rep:
        return
    cm = np.array(rep["confusion_matrix"], dtype=float)
    norm = cm / cm.sum(axis=1, keepdims=True)
    labels = rep["labels"]
    fig, ax = plt.subplots(figsize=(4.6, 4.0))
    ax.imshow(norm, cmap=BLUE_RAMP, vmin=0, vmax=1)
    for i in range(len(labels)):
        for j in range(len(labels)):
            ax.text(j, i, f"{norm[i, j]:.1%}\n({int(cm[i, j])})", ha="center", va="center", fontsize=8,
                    color="white" if norm[i, j] > 0.55 else INK)
    ax.set_xticks(range(len(labels)), labels)
    ax.set_yticks(range(len(labels)), labels)
    ax.set_xlabel("predicted")
    ax.set_ylabel("true")
    ax.grid(False)
    ax.set_title(f"Confusion matrix — test accuracy {rep['metrics']['accuracy']:.2%}")
    _save(fig, "confusion_matrix.png")
    plt.close(fig)

    fig, ax = plt.subplots(figsize=(5, 2.6))
    f1 = [rep["per_class"][c]["f1"] for c in labels]
    bars = ax.barh(labels, f1, color=SERIES[0], height=0.6)
    _bar_labels(ax, bars, "{:.3f}", pad=False)
    ax.axvline(0.90, color=INK2, ls="--", lw=1.2, label="target F1 0.90", zorder=0)
    ax.set_xlim(0.5, 1.06)
    ax.invert_yaxis()
    ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.14), fontsize=8)
    ax.set_title("F1 per topic (TF-IDF + Logistic Regression)")
    ax.grid(axis="y", visible=False)
    _save(fig, "f1_per_class.png")
    plt.close(fig)


def search(plt):
    rep = _load("search_eval.json")
    if not rep:
        return
    names = ["semantic", "keyword OR", "keyword AND"]
    keys = ["semantic", "keyword_or", "keyword_and"]
    fig, axes = plt.subplots(1, 2, figsize=(9, 2.8))
    bars = axes[0].barh(names, [rep[k]["p_at_k"] for k in keys], color=SERIES[0], height=0.6)
    _bar_labels(axes[0], bars, "{:.3f}", pad=False)
    axes[0].set_xlim(0, 1.15)
    axes[0].set_title(f"Precision@{rep['k']} ({rep['queries']} test-title queries)")
    bars = axes[1].barh(names, [rep[k]["zero_result_rate"] for k in keys], color=SERIES[1], height=0.6)
    _bar_labels(axes[1], bars, "{:.1%}", pad=False)
    axes[1].set_xlim(0, 1.15)
    axes[1].set_title("Queries with zero results")
    for ax in axes:
        ax.invert_yaxis()
        ax.grid(axis="y", visible=False)
    _save(fig, "search_quality.png")
    plt.close(fig)


def data(plt):
    rep = _load("process_report_x1.json")
    if rep and rep.get("quality"):
        q = rep["quality"]
        steps = [("raw rows", q["raw_rows"]), ("valid label & fields", q["valid_rows"]),
                 ("≥ 3 tokens", q["after_length_filter"]), ("deduplicated", q["after_dedup"]),
                 ("leakage-free (written)", sum(q["written"].values()))]
        fig, ax = plt.subplots(figsize=(6, 2.6))
        bars = ax.barh([s for s, _ in steps], [n for _, n in steps], color=SERIES[0], height=0.6)
        _bar_labels(ax, bars, "{:,.0f}")
        ax.invert_yaxis()
        ax.set_title("Data-quality funnel (Spark processing)")
        ax.grid(axis="y", visible=False)
        _save(fig, "data_quality.png")
        plt.close(fig)
    if rep and rep.get("gold"):
        stats = [r for r in rep["gold"]["category_stats"] if r["split"] == "train"]
        fig, ax = plt.subplots(figsize=(5, 2.6))
        bars = ax.barh([r["category"] for r in stats], [r["avg_tokens"] for r in stats], color=SERIES[0], height=0.6)
        _bar_labels(ax, bars, "{:.1f}")
        ax.invert_yaxis()
        ax.set_title("Average tokens per article (train)")
        ax.grid(axis="y", visible=False)
        _save(fig, "tokens_per_category.png")
        plt.close(fig)
    emb = _load("embed_report.json")
    if emb and emb.get("rows_per_worker_host"):
        hosts = sorted(emb["rows_per_worker_host"].items())
        fig, ax = plt.subplots(figsize=(5, 2.2))
        bars = ax.barh([h for h, _ in hosts], [n for _, n in hosts], color=SERIES[2], height=0.6)
        _bar_labels(ax, bars, "{:,.0f}")
        ax.invert_yaxis()
        ax.set_title(f"Articles embedded per laptop ({emb['throughput_rows_per_s']} rows/s total)")
        ax.grid(axis="y", visible=False)
        _save(fig, "embed_work_per_laptop.png")
        plt.close(fig)


def main():
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    _style()
    for fn in (data, classifier, search, scaling):
        try:
            fn(plt)
        except Exception as e:  # one missing result must not block the others
            print(f"  skipped {fn.__name__}: {e}")


if __name__ == "__main__":
    main()
