#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Comprehensive analysis of PostgreSQL vs Neo4j benchmark results.

Generates:
  1. Summary heatmap — winner per (query × dataset)
  2. Speed-up bar chart — Neo4j speedup ratio per query
  3. Performance scaling chart — time vs dataset size for key queries
  4. Category comparison — transactional / analytical / deep-graph
  5. Text summary report saved to results/analysis_report.txt
"""

import json
import statistics
from pathlib import Path
from collections import defaultdict

import sys
import io
# Force UTF-8 stdout on Windows to support emoji / Cyrillic in print()
if sys.stdout.encoding and sys.stdout.encoding.lower() not in ("utf-8", "utf8"):
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")

import numpy as np
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.patches as mpatches
from matplotlib.colors import TwoSlopeNorm
import matplotlib.gridspec as gridspec

# ─── Paths ───────────────────────────────────────────────────────────────────
BASE_DIR = Path(__file__).parent.parent.resolve()
RESULTS_BASE = BASE_DIR / "results" / "varied"
CHARTS_DIR = BASE_DIR / "charts"
CHARTS_DIR.mkdir(exist_ok=True)

FOLDERS = ["poor", "medium", "rich"]
FOLDER_LABELS = {
    "poor":   "Слабый (1.5 CPU / 3 GB)",
    "medium": "Средний (3 CPU / 6 GB)",
    "rich":   "Мощный (6 CPU / 57 GB)",
}

DEFAULT_USER_COUNT = {
    "super-tiny":  5_000,
    "tiny":        10_000,
    "very-small":  20_000,
    "small":       50_000,
    "medium":     100_000,
    "large":      250_000,
    "x-large":    500_000,
}

QUERY_CATEGORIES = {
    "transactional": [
        "friends_of_friends",
        "friend_recommendations",
    ],
    "analytical": [
        "cohort_analysis",
    ],
    "deep_graph": [
        "shortest_path_length",
    ],
    "neo4j_advantage": [
        "bfs_5hop",
        "mutual_reachable_3hop",
    ],
}

QUERY_LABELS = {
    "simple_friends":         "Прямые друзья (1-hop)",
    "friends_of_friends":     "Друзья друзей (2-hop)",
    "mutual_friends":         "Общие друзья",
    "friend_recommendations": "Рекомендации друзей",
    "shortest_path":          "Кратчайший путь (depth≤4)",
    "cohort_analysis":        "Когортный анализ",
    "social_cities":          "Межгородские связи",
    "age_gap_analysis":       "Разница в возрасте",
    "network_growth":         "Рост сети",
    "age_clustering":         "Кластеризация по возрасту",
    "deep_traversal_3hop":    "3-hop обход",
    "triangle_count":         "Треугольники",
    "shortest_path_length":   "Длина пути (depth≤5)",
    "jaccard_similarity":     "Индекс Жаккара",
    # Neo4j-advantage
    "bfs_5hop":               "BFS 5-hop (5 прыжков)",
    "path_count_3hop":        "Пути длиной 3 (A→B)",
    "ego_density":            "Плотность эго-сети",
    "mutual_reachable_3hop":  "Двойной BFS 3-hop",
}

ARTICLE_QUERIES = (
    "shortest_path_length",
    "bfs_5hop",
    "mutual_reachable_3hop",
    "friends_of_friends",
    "friend_recommendations",
    "cohort_analysis",
)

DATASET_ORDER = [
    "super-tiny", "tiny", "very-small", "small", "medium", "large", "x-large"
]

PG_COLOR  = "#C0392B"
NEO_COLOR = "#2980B9"

# ─── Data loading ─────────────────────────────────────────────────────────────

def load_all_results():
    """Returns list of dicts with keys: folder, dataset, users, pg, neo4j"""
    records = []
    for folder in FOLDERS:
        folder_path = RESULTS_BASE / folder
        if not folder_path.exists():
            continue
        for f in sorted(folder_path.glob("results_*.json")):
            # Skip count-only files for base analysis
            if "count_only" in f.name:
                continue
            try:
                with open(f, encoding="utf-8") as fp:
                    js = json.load(fp)
                dataset = js["metadata"]["dataset"]
                users = (
                    js["metadata"].get("users")
                    or js["metadata"].get("dataset_size", {}).get("users_count")
                    or DEFAULT_USER_COUNT.get(dataset, 0)
                )
                records.append({
                    "folder": folder,
                    "dataset": dataset,
                    "users": users,
                    "pg":    js.get("postgres", {}),
                    "neo4j": js.get("neo4j", {}),
                })
            except Exception as e:
                print(f"  ⚠️ Пропускаем {f.name}: {e}")
    return records


def aggregate_records(records):
    """
    Aggregate multiple runs (same folder+dataset) → single avg_time per query.
    Also aggregates ttfr_avg (time-to-first-result) when present.
    Returns: {folder: {dataset: {query: {pg, neo4j, pg_ttfr, neo4j_ttfr}}}}
    """
    raw = defaultdict(lambda: defaultdict(lambda: defaultdict(
        lambda: {"pg": [], "neo4j": [], "pg_ttfr": [], "neo4j_ttfr": []}
    )))
    users_map = {}

    for rec in records:
        folder  = rec["folder"]
        dataset = rec["dataset"]
        users_map[(folder, dataset)] = rec["users"]

        for qn, qdata in rec["pg"].items():
            avg = qdata.get("avg_time")
            if avg is not None:
                raw[folder][dataset][qn]["pg"].append(avg)
            ttfr = qdata.get("ttfr_avg")
            if ttfr is not None:
                raw[folder][dataset][qn]["pg_ttfr"].append(ttfr)

        for qn, qdata in rec["neo4j"].items():
            avg = qdata.get("avg_time")
            if avg is not None:
                raw[folder][dataset][qn]["neo4j"].append(avg)
            ttfr = qdata.get("ttfr_avg")
            if ttfr is not None:
                raw[folder][dataset][qn]["neo4j_ttfr"].append(ttfr)

    # Collapse lists → mean
    agg = {}
    for folder, ds_dict in raw.items():
        agg[folder] = {}
        for dataset, q_dict in ds_dict.items():
            agg[folder][dataset] = {}
            for qn, times in q_dict.items():
                pg_avg      = statistics.mean(times["pg"])       if times["pg"]       else None
                neo_avg     = statistics.mean(times["neo4j"])    if times["neo4j"]    else None
                pg_ttfr     = statistics.mean(times["pg_ttfr"])  if times["pg_ttfr"]  else None
                neo_ttfr    = statistics.mean(times["neo4j_ttfr"]) if times["neo4j_ttfr"] else None
                agg[folder][dataset][qn] = {
                    "pg": pg_avg, "neo4j": neo_avg,
                    "pg_ttfr": pg_ttfr, "neo4j_ttfr": neo_ttfr,
                }

    return agg, users_map


def average_across_folders(agg, users_map):
    """
    Average the aggregated values across all folders.
    Returns: {dataset: {query: {pg, neo4j, pg_ttfr, neo4j_ttfr}}}, users_by_dataset
    """
    combined = defaultdict(lambda: defaultdict(
        lambda: {"pg": [], "neo4j": [], "pg_ttfr": [], "neo4j_ttfr": []}
    ))
    users_by_dataset = {}

    for folder, ds_dict in agg.items():
        for dataset, q_dict in ds_dict.items():
            for qn, vals in q_dict.items():
                if vals.get("pg")        is not None: combined[dataset][qn]["pg"].append(vals["pg"])
                if vals.get("neo4j")     is not None: combined[dataset][qn]["neo4j"].append(vals["neo4j"])
                if vals.get("pg_ttfr")   is not None: combined[dataset][qn]["pg_ttfr"].append(vals["pg_ttfr"])
                if vals.get("neo4j_ttfr") is not None: combined[dataset][qn]["neo4j_ttfr"].append(vals["neo4j_ttfr"])

    for folder in agg:
        for dataset in agg[folder]:
            key = (folder, dataset)
            if key in users_map:
                users_by_dataset[dataset] = users_map[key]

    avg = {}
    for dataset, q_dict in combined.items():
        avg[dataset] = {}
        for qn, vals in q_dict.items():
            avg[dataset][qn] = {
                "pg":         statistics.mean(vals["pg"])         if vals["pg"]         else None,
                "neo4j":      statistics.mean(vals["neo4j"])      if vals["neo4j"]      else None,
                "pg_ttfr":    statistics.mean(vals["pg_ttfr"])    if vals["pg_ttfr"]    else None,
                "neo4j_ttfr": statistics.mean(vals["neo4j_ttfr"]) if vals["neo4j_ttfr"] else None,
            }

    return avg, users_by_dataset


# ─── Chart 1: Summary heatmap ─────────────────────────────────────────────────

def plot_heatmap(avg_data, users_by_dataset):
    """Winner heatmap: ratio = pg_time/neo4j_time. >1 → Neo4j wins, <1 → PG wins."""
    all_queries = sorted({q for ds in avg_data.values() for q in ds})
    datasets_sorted = sorted(
        [d for d in avg_data if d in users_by_dataset],
        key=lambda d: users_by_dataset.get(d, 0)
    )

    matrix = np.full((len(all_queries), len(datasets_sorted)), np.nan)
    for j, ds in enumerate(datasets_sorted):
        for i, q in enumerate(all_queries):
            vals = avg_data.get(ds, {}).get(q, {})
            pg, neo = vals.get("pg"), vals.get("neo4j")
            if pg and neo and neo > 0:
                matrix[i, j] = pg / neo  # >1 Neo4j faster, <1 PG faster

    fig, ax = plt.subplots(figsize=(max(10, len(datasets_sorted) * 1.5 + 3),
                                    max(8, len(all_queries) * 0.6 + 2)))

    # Symmetric log colormap centered at 1
    vmax = np.nanmax(np.abs(np.log2(matrix[~np.isnan(matrix)]))) if not np.all(np.isnan(matrix)) else 1
    vmax = max(vmax, 0.5)

    log_matrix = np.where(np.isnan(matrix), np.nan, np.log2(matrix))
    norm = TwoSlopeNorm(vmin=-vmax, vcenter=0, vmax=vmax)
    im = ax.imshow(log_matrix, cmap="RdYlGn", norm=norm, aspect="auto")

    # Labels
    xlabels = [f"{ds}\n({DEFAULT_USER_COUNT.get(ds, users_by_dataset.get(ds, 0))//1000}k)"
               for ds in datasets_sorted]
    ylabels = [QUERY_LABELS.get(q, q) for q in all_queries]

    ax.set_xticks(range(len(datasets_sorted)))
    ax.set_xticklabels(xlabels, fontsize=9)
    ax.set_yticks(range(len(all_queries)))
    ax.set_yticklabels(ylabels, fontsize=9)

    # Annotate cells
    for i in range(len(all_queries)):
        for j in range(len(datasets_sorted)):
            val = matrix[i, j]
            if not np.isnan(val):
                label = f"{val:.1f}x" if val >= 0.1 else f"{val:.2f}x"
                color = "white" if abs(log_matrix[i, j]) > vmax * 0.6 else "black"
                ax.text(j, i, label, ha="center", va="center", fontsize=7.5,
                        fontweight="bold", color=color)

    cbar = fig.colorbar(im, ax=ax, pad=0.02)
    cbar.set_label("log₂(PG_time / Neo4j_time)\n+: Neo4j быстрее   -: PG быстрее", fontsize=9)

    ax.set_title(
        "Карта победителей: PostgreSQL vs Neo4j\n"
        "(зелёный = Neo4j быстрее, красный = PostgreSQL быстрее)",
        fontsize=13, fontweight="bold", pad=14
    )
    ax.set_xlabel("Датасет (размер)", fontsize=10)
    ax.set_ylabel("Запрос", fontsize=10)

    plt.tight_layout()
    path = CHARTS_DIR / "winner_heatmap.png"
    plt.savefig(path, dpi=150, bbox_inches="tight")
    plt.close()
    print(f"  ✅ {path.name}")
    return path


# ─── Chart 2: Speedup bar chart ───────────────────────────────────────────────

def plot_speedup_bars(avg_data, users_by_dataset):
    """Average speedup ratio across all datasets, grouped by query category."""
    speedups = {}
    for q in {q for ds in avg_data.values() for q in ds}:
        ratios = []
        for ds, q_dict in avg_data.items():
            vals = q_dict.get(q, {})
            pg, neo = vals.get("pg"), vals.get("neo4j")
            if pg and neo and neo > 0:
                ratios.append(pg / neo)
        if ratios:
            speedups[q] = statistics.median(ratios)

    if not speedups:
        return

    # Group by category
    ordered_queries = []
    colors = []
    cat_colors = {
        "transactional":  "#3498DB",
        "analytical":     "#E67E22",
        "deep_graph":     "#27AE60",
        "neo4j_advantage":"#8E44AD",
    }
    cat_labels = {
        "transactional":  "Транзакционные",
        "analytical":     "Аналитические",
        "deep_graph":     "Deep Graph",
        "neo4j_advantage":"Neo4j Advantage",
    }

    for cat, queries in QUERY_CATEGORIES.items():
        for q in queries:
            if q in speedups:
                ordered_queries.append((q, speedups[q], cat))

    if not ordered_queries:
        return

    labels  = [QUERY_LABELS.get(q, q) for q, _, _ in ordered_queries]
    values  = [v for _, v, _ in ordered_queries]
    bar_colors = [cat_colors[cat] for _, _, cat in ordered_queries]

    fig, ax = plt.subplots(figsize=(14, max(6, len(ordered_queries) * 0.55 + 2)))

    bars = ax.barh(labels, values, color=bar_colors, edgecolor="white", linewidth=0.5, height=0.65)

    ax.axvline(1.0, color="black", linewidth=1.5, linestyle="--", alpha=0.7, label="Паритет (1.0x)")

    for bar, val in zip(bars, values):
        x = bar.get_width()
        label = f"{val:.2f}x"
        ha = "left" if x >= 1 else "right"
        offset = 0.04 if x >= 1 else -0.04
        ax.text(x + offset, bar.get_y() + bar.get_height() / 2,
                label, va="center", ha=ha, fontsize=8.5, fontweight="bold")

    legend_patches = [mpatches.Patch(color=cat_colors[cat], label=cat_labels[cat])
                      for cat in cat_colors if any(ct == cat for _, _, ct in ordered_queries)]
    ax.legend(handles=legend_patches, loc="lower right", fontsize=9, framealpha=0.9)

    ax.set_xlabel("Медианный коэффициент ускорения\n(Neo4j_time / PG_time → >1 означает: Neo4j быстрее)", fontsize=10)
    ax.set_title(
        "Медианный коэффициент скорости: Neo4j vs PostgreSQL\n"
        "(по всем датасетам и конфигурациям)",
        fontsize=13, fontweight="bold"
    )
    ax.set_xlim(left=0)
    ax.grid(axis="x", alpha=0.3)

    plt.tight_layout()
    path = CHARTS_DIR / "speedup_bars.png"
    plt.savefig(path, dpi=150, bbox_inches="tight")
    plt.close()
    print(f"  ✅ {path.name}")
    return path


# ─── Chart 3: Scaling chart for key queries ───────────────────────────────────

def plot_scaling(agg, users_by_dataset):
    """Performance scaling (time vs users) for each query, PG and Neo4j lines."""

    all_queries = sorted({q for f in agg.values() for ds in f.values() for q in ds})

    # Build per-folder lines
    datasets_sorted = sorted(
        set(users_by_dataset.keys()),
        key=lambda d: users_by_dataset.get(d, 0)
    )

    for q in all_queries:
        fig, ax = plt.subplots(figsize=(12, 6))

        folder_colors_pg  = {"poor": "#FFB6C1", "medium": "#FF7F7F", "rich": "#FF4500"}
        folder_colors_neo = {"poor": "#ADD8E6", "medium": "#87CEEB", "rich": "#1E90FF"}

        # per-folder thin lines
        for folder in FOLDERS:
            if folder not in agg:
                continue
            xs_pg, ys_pg = [], []
            xs_neo, ys_neo = [], []
            for ds in datasets_sorted:
                vals = agg[folder].get(ds, {}).get(q, {})
                uc = users_by_dataset.get(ds)
                if uc is None:
                    continue
                if vals.get("pg") is not None:
                    xs_pg.append(uc); ys_pg.append(vals["pg"] * 1000)
                if vals.get("neo4j") is not None:
                    xs_neo.append(uc); ys_neo.append(vals["neo4j"] * 1000)

            if xs_pg:
                ax.plot(xs_pg, ys_pg, color=folder_colors_pg[folder], linewidth=1.5,
                        alpha=0.6, marker="o", markersize=4,
                        label=f"PG {FOLDER_LABELS[folder].split()[0]}")
            if xs_neo:
                ax.plot(xs_neo, ys_neo, color=folder_colors_neo[folder], linewidth=1.5,
                        alpha=0.6, linestyle="--", marker="s", markersize=4,
                        label=f"Neo4j {FOLDER_LABELS[folder].split()[0]}")

        # Average bold lines
        xs_avg_pg, ys_avg_pg = [], []
        xs_avg_neo, ys_avg_neo = [], []
        for ds in datasets_sorted:
            uc = users_by_dataset.get(ds)
            if uc is None:
                continue
            pg_vals  = [agg[f].get(ds, {}).get(q, {}).get("pg")    for f in FOLDERS if f in agg]
            neo_vals = [agg[f].get(ds, {}).get(q, {}).get("neo4j") for f in FOLDERS if f in agg]
            pg_vals  = [v for v in pg_vals  if v is not None]
            neo_vals = [v for v in neo_vals if v is not None]
            if pg_vals:
                xs_avg_pg.append(uc);  ys_avg_pg.append(statistics.mean(pg_vals) * 1000)
            if neo_vals:
                xs_avg_neo.append(uc); ys_avg_neo.append(statistics.mean(neo_vals) * 1000)

        if xs_avg_pg:
            ax.plot(xs_avg_pg, ys_avg_pg, color=PG_COLOR, linewidth=3,
                    marker="o", markersize=7, label="PostgreSQL СРЕДНЕЕ", zorder=5)
        if xs_avg_neo:
            ax.plot(xs_avg_neo, ys_avg_neo, color=NEO_COLOR, linewidth=3,
                    linestyle="--", marker="s", markersize=7, label="Neo4j СРЕДНЕЕ", zorder=5)

        ax.set_xlabel("Количество пользователей", fontsize=11)
        ax.set_ylabel("Среднее время выполнения (мс)", fontsize=11)
        ax.set_title(
            f"Масштабируемость: {QUERY_LABELS.get(q, q)}\nPostgreSQL vs Neo4j",
            fontsize=13, fontweight="bold"
        )
        ax.set_xscale("log")
        ax.grid(True, which="both", linestyle="--", alpha=0.35)
        ax.legend(fontsize=8, ncol=2, loc="upper left")

        plt.tight_layout()
        path = CHARTS_DIR / f"scaling_{q}.png"
        plt.savefig(path, dpi=140, bbox_inches="tight")
        plt.close()

    print(f"  ✅ {len(all_queries)} scaling-графиков сохранено")


# ─── Chart 4: Category summary bars ──────────────────────────────────────────

def plot_category_summary(avg_data, users_by_dataset):
    """Bar chart comparing PG vs Neo4j median time by category for each dataset."""
    cat_order = ["transactional", "analytical", "deep_graph", "neo4j_advantage"]
    cat_labels = {
        "transactional":  "Транзакционные\n(1-2 hop)",
        "analytical":     "Аналитические\n(full-scan)",
        "deep_graph":     "Deep Graph\n(3+ hop, паттерны)",
        "neo4j_advantage":"Neo4j Advantage\n(BFS 5-hop, плотность...)",
    }

    datasets = sorted(
        [d for d in avg_data if d in users_by_dataset],
        key=lambda d: users_by_dataset[d]
    )
    if not datasets:
        return

    fig, axes = plt.subplots(1, len(cat_order), figsize=(5.5 * len(cat_order), 7), sharey=False)

    for ax, cat in zip(axes, cat_order):
        queries = QUERY_CATEGORIES[cat]
        pg_times_by_ds  = []
        neo_times_by_ds = []
        x_labels = []

        for ds in datasets:
            pg_vals  = [avg_data[ds].get(q, {}).get("pg")    for q in queries if avg_data.get(ds, {}).get(q, {}).get("pg")]
            neo_vals = [avg_data[ds].get(q, {}).get("neo4j") for q in queries if avg_data.get(ds, {}).get(q, {}).get("neo4j")]
            if not pg_vals and not neo_vals:
                continue
            pg_med  = statistics.median(pg_vals)  * 1000 if pg_vals  else None
            neo_med = statistics.median(neo_vals) * 1000 if neo_vals else None
            if pg_med is not None and neo_med is not None:
                pg_times_by_ds.append(pg_med)
                neo_times_by_ds.append(neo_med)
                x_labels.append(f"{users_by_dataset[ds]//1000}k")

        if not x_labels:
            ax.set_title(cat_labels[cat])
            ax.text(0.5, 0.5, "Нет данных", transform=ax.transAxes,
                    ha="center", va="center", fontsize=12)
            continue

        x = np.arange(len(x_labels))
        width = 0.35
        bars_pg  = ax.bar(x - width/2, pg_times_by_ds,  width, label="PostgreSQL", color=PG_COLOR,  alpha=0.85)
        bars_neo = ax.bar(x + width/2, neo_times_by_ds, width, label="Neo4j",      color=NEO_COLOR, alpha=0.85)

        ax.set_xticks(x)
        ax.set_xticklabels(x_labels, fontsize=9)
        ax.set_xlabel("Датасет", fontsize=10)
        ax.set_ylabel("Медианное время (мс)", fontsize=10)
        ax.set_title(cat_labels[cat], fontsize=11, fontweight="bold")
        ax.legend(fontsize=9)
        ax.grid(axis="y", alpha=0.3)
        ax.set_yscale("log")

    fig.suptitle(
        "Сравнение медианного времени выполнения по категориям\nPostgreSQL vs Neo4j",
        fontsize=14, fontweight="bold", y=1.02
    )
    plt.tight_layout()
    path = CHARTS_DIR / "category_comparison.png"
    plt.savefig(path, dpi=150, bbox_inches="tight")
    plt.close()
    print(f"  ✅ {path.name}")


# ─── Chart 5: Overall winner dashboard ───────────────────────────────────────

def plot_dashboard(avg_data, users_by_dataset, agg):
    """
    2×2 dashboard:
    top-left:  Heatmap (already saved separately, embedded here too)
    top-right: Speedup bars
    bottom:    Two scaling charts (friends_of_friends + shortest_path)
    """
    fig = plt.figure(figsize=(22, 18))
    gs = gridspec.GridSpec(2, 2, figure=fig, hspace=0.45, wspace=0.35)

    # ── Top-left: speedup bars ────────────────────────────────────────────────
    ax_bars = fig.add_subplot(gs[0, 0])
    speedups = {}
    for q in {q for ds in avg_data.values() for q in ds}:
        ratios = []
        for ds, q_dict in avg_data.items():
            vals = q_dict.get(q, {})
            pg, neo = vals.get("pg"), vals.get("neo4j")
            if pg and neo and neo > 0:
                ratios.append(pg / neo)
        if ratios:
            speedups[q] = statistics.median(ratios)

    ordered = []
    cat_colors = {"transactional": "#3498DB", "analytical": "#E67E22", "deep_graph": "#27AE60", "neo4j_advantage": "#8E44AD"}
    for cat, queries in QUERY_CATEGORIES.items():
        for q in queries:
            if q in speedups:
                ordered.append((q, speedups[q], cat))

    if ordered:
        labels  = [QUERY_LABELS.get(q, q) for q, _, _ in ordered]
        values  = [v for _, v, _ in ordered]
        colors_ = [cat_colors[c] for _, _, c in ordered]
        ax_bars.barh(labels, values, color=colors_, edgecolor="white", linewidth=0.5, height=0.65)
        ax_bars.axvline(1.0, color="black", linewidth=1.5, linestyle="--", alpha=0.7)
        for i, (v, l) in enumerate(zip(values, labels)):
            offset = 0.03
            ax_bars.text(v + offset, i, f"{v:.2f}x", va="center", fontsize=7.5, fontweight="bold")
        ax_bars.set_xlabel("Медианный коэффициент (Neo4j/PG)\n>1 = Neo4j быстрее", fontsize=9)
        ax_bars.set_title("Ускорение Neo4j vs PostgreSQL", fontsize=11, fontweight="bold")
        ax_bars.grid(axis="x", alpha=0.3)
        ax_bars.set_xlim(left=0)
        legend_patches = [mpatches.Patch(color=c, label=n)
                          for n, c in [("Транзакционные", "#3498DB"),
                                       ("Аналитические", "#E67E22"),
                                       ("Deep Graph", "#27AE60")]]
        ax_bars.legend(handles=legend_patches, fontsize=8, loc="lower right")

    # ── Top-right: winner count pie ───────────────────────────────────────────
    ax_pie = fig.add_subplot(gs[0, 1])
    pg_wins = neo_wins = ties = 0
    for ds in avg_data:
        for q, vals in avg_data[ds].items():
            pg, neo = vals.get("pg"), vals.get("neo4j")
            if pg and neo:
                ratio = pg / neo
                if ratio > 1.05:
                    neo_wins += 1
                elif ratio < 0.95:
                    pg_wins += 1
                else:
                    ties += 1

    total = pg_wins + neo_wins + ties
    if total > 0:
        sizes  = [neo_wins, pg_wins, ties]
        labels_pie = [f"Neo4j быстрее\n({neo_wins})", f"PG быстрее\n({pg_wins})", f"~Паритет\n({ties})"]
        explode = (0.05, 0.05, 0.0)
        colors_pie = [NEO_COLOR, PG_COLOR, "#BDC3C7"]
        wedges, texts, autotexts = ax_pie.pie(
            sizes, labels=labels_pie, colors=colors_pie,
            explode=explode, autopct="%1.0f%%",
            startangle=90, textprops={"fontsize": 10}
        )
        for at in autotexts:
            at.set_fontsize(11)
            at.set_fontweight("bold")
    ax_pie.set_title(
        f"Распределение побед\n({total} пар (запрос × датасет))",
        fontsize=11, fontweight="bold"
    )

    # ── Bottom: scaling for 2 representative queries ──────────────────────────
    rep_queries = ["friends_of_friends", "deep_traversal_3hop"]
    available = {q for ds in avg_data.values() for q in ds}
    rep_queries = [q for q in rep_queries if q in available]
    if not rep_queries:
        rep_queries = sorted(available)[:2]

    for ax_idx, q in enumerate(rep_queries[:2]):
        ax = fig.add_subplot(gs[1, ax_idx])
        datasets_sorted = sorted(
            set(users_by_dataset.keys()),
            key=lambda d: users_by_dataset[d]
        )
        xs_pg, ys_pg = [], []
        xs_neo, ys_neo = [], []
        for ds in datasets_sorted:
            uc = users_by_dataset.get(ds)
            if uc is None:
                continue
            pg_vals  = [agg[f].get(ds, {}).get(q, {}).get("pg")    for f in FOLDERS if f in agg]
            neo_vals = [agg[f].get(ds, {}).get(q, {}).get("neo4j") for f in FOLDERS if f in agg]
            pg_vals  = [v for v in pg_vals  if v is not None]
            neo_vals = [v for v in neo_vals if v is not None]
            if pg_vals:  xs_pg.append(uc);  ys_pg.append(statistics.mean(pg_vals)  * 1000)
            if neo_vals: xs_neo.append(uc); ys_neo.append(statistics.mean(neo_vals) * 1000)

        if xs_pg:
            ax.plot(xs_pg,  ys_pg,  color=PG_COLOR,  linewidth=2.5, marker="o", markersize=7,
                    label="PostgreSQL", zorder=5)
        if xs_neo:
            ax.plot(xs_neo, ys_neo, color=NEO_COLOR, linewidth=2.5, linestyle="--",
                    marker="s", markersize=7, label="Neo4j", zorder=5)

        ax.set_xscale("log")
        ax.set_xlabel("Кол-во пользователей", fontsize=9)
        ax.set_ylabel("Время (мс)", fontsize=9)
        ax.set_title(f"Масштабируемость: {QUERY_LABELS.get(q, q)}", fontsize=10, fontweight="bold")
        ax.legend(fontsize=9)
        ax.grid(True, which="both", linestyle="--", alpha=0.3)

    fig.suptitle(
        "PostgreSQL vs Neo4j — Итоговый дашборд\nБенчмарк социальной сети",
        fontsize=16, fontweight="bold", y=1.01
    )

    path = CHARTS_DIR / "dashboard.png"
    plt.savefig(path, dpi=150, bbox_inches="tight")
    plt.close()
    print(f"  ✅ {path.name}")


# ─── Chart 6: TTFR comparison for neo4j-advantage queries ────────────────────

def plot_ttfr_comparison(avg_data, users_by_dataset):
    """
    For each neo4j-advantage query: grouped bar chart showing
    PG full time, PG TTFR, Neo4j full time, Neo4j TTFR (server-side)
    across all available dataset sizes.
    """
    neo4j_adv_queries = QUERY_CATEGORIES["neo4j_advantage"]

    # Collect queries that have any data
    active_queries = [
        q for q in neo4j_adv_queries
        if any(
            avg_data.get(ds, {}).get(q, {}).get("pg") is not None
            or avg_data.get(ds, {}).get(q, {}).get("neo4j") is not None
            for ds in avg_data
        )
    ]
    if not active_queries:
        print("  ⚠️  TTFR chart: нет данных для neo4j-advantage запросов")
        return

    datasets_sorted = sorted(
        [d for d in avg_data if d in users_by_dataset],
        key=lambda d: users_by_dataset[d]
    )

    n_queries = len(active_queries)
    fig, axes = plt.subplots(1, n_queries,
                             figsize=(5 * n_queries, 6),
                             squeeze=False)

    bar_w = 0.18
    bar_positions = np.array([-1.5, -0.5, 0.5, 1.5]) * bar_w

    bar_colors = {
        "pg_full":   "#E74C3C",
        "pg_ttfr":   "#F1948A",
        "neo_full":  "#2980B9",
        "neo_ttfr":  "#7FB3D3",
    }
    bar_labels = {
        "pg_full":  "PG полный",
        "pg_ttfr":  "PG TTFR",
        "neo_full": "Neo4j полный",
        "neo_ttfr": "Neo4j TTFR (сервер)",
    }

    for ax, q in zip(axes[0], active_queries):
        x_ticks = []
        x_labels = []

        for idx, ds in enumerate(datasets_sorted):
            vals = avg_data.get(ds, {}).get(q, {})
            pg_full  = vals.get("pg")
            pg_ttfr  = vals.get("pg_ttfr")
            neo_full = vals.get("neo4j")
            neo_ttfr = vals.get("neo4j_ttfr")

            if pg_full is None and neo_full is None:
                continue

            cx = len(x_ticks)  # center x position
            x_ticks.append(cx)
            x_labels.append(f"{users_by_dataset[ds]//1000}k")

            for offset, val, key in [
                (bar_positions[0], pg_full,  "pg_full"),
                (bar_positions[1], pg_ttfr,  "pg_ttfr"),
                (bar_positions[2], neo_full, "neo_full"),
                (bar_positions[3], neo_ttfr, "neo_ttfr"),
            ]:
                if val is not None:
                    ax.bar(cx + offset, val * 1000, bar_w,
                           color=bar_colors[key], alpha=0.85, edgecolor="white")

        ax.set_xticks(range(len(x_ticks)))
        ax.set_xticklabels(x_labels, fontsize=8)
        ax.set_xlabel("Размер датасета", fontsize=9)
        ax.set_ylabel("Время (мс)", fontsize=9)
        ax.set_title(QUERY_LABELS.get(q, q), fontsize=10, fontweight="bold")
        ax.set_yscale("log")
        ax.grid(axis="y", alpha=0.3, which="both")

    # Shared legend
    patches = [mpatches.Patch(color=bar_colors[k], label=bar_labels[k])
               for k in ("pg_full", "pg_ttfr", "neo_full", "neo_ttfr")]
    fig.legend(handles=patches, loc="lower center", ncol=4, fontsize=9,
               bbox_to_anchor=(0.5, -0.05), framealpha=0.9)

    fig.suptitle(
        "TTFR vs Полное время: Neo4j-advantage запросы\n"
        "(TTFR Neo4j = server-side result_available_after; TTFR PG = время до fetchone)",
        fontsize=12, fontweight="bold"
    )
    plt.tight_layout(rect=[0, 0.07, 1, 1])
    path = CHARTS_DIR / "neo4j_advantage_ttfr.png"
    plt.savefig(path, dpi=150, bbox_inches="tight")
    plt.close()
    print(f"  ✅ {path.name}")
    return path


# ─── Chart 6b: Compute vs Return — per category ──────────────────────────────

def _plot_compute_vs_return_for_category(avg_data, users_by_dataset,
                                         category_key, category_label,
                                         filename):
    """
    Grouped bars для одной категории: для каждого запроса × datasetsize
    показываем 4 бара: PG full, PG TTFR (compute), Neo4j full, Neo4j TTFR.

    full  = полное время (compute + возврат клиенту)
    TTFR  = чистое время вычисления (для PG — до fetchone, для Neo4j —
            server-side result_available_after)
    return-time (передача) визуально = full − TTFR (разница высот баров).
    """
    queries = QUERY_CATEGORIES.get(category_key, [])

    active_queries = [
        q for q in queries
        if any(
            avg_data.get(ds, {}).get(q, {}).get("pg") is not None
            or avg_data.get(ds, {}).get(q, {}).get("neo4j") is not None
            for ds in avg_data
        )
    ]
    if not active_queries:
        print(f"  ⚠️  {filename}: нет данных для категории {category_key}")
        return None

    datasets_sorted = sorted(
        [d for d in avg_data if d in users_by_dataset],
        key=lambda d: users_by_dataset[d]
    )

    n_queries = len(active_queries)
    ncols = min(n_queries, 3)
    nrows = (n_queries + ncols - 1) // ncols

    fig, axes = plt.subplots(nrows, ncols,
                             figsize=(5.5 * ncols, 5 * nrows),
                             squeeze=False)

    bar_w = 0.18
    bar_positions = np.array([-1.5, -0.5, 0.5, 1.5]) * bar_w

    bar_colors = {
        "pg_full":   "#E74C3C",
        "pg_ttfr":   "#F1948A",
        "neo_full":  "#2980B9",
        "neo_ttfr":  "#7FB3D3",
    }
    bar_labels = {
        "pg_full":  "PG полный (full)",
        "pg_ttfr":  "PG TTFR (compute)",
        "neo_full": "Neo4j полный (full)",
        "neo_ttfr": "Neo4j TTFR (compute, server-side)",
    }

    for idx, q in enumerate(active_queries):
        ax = axes[idx // ncols][idx % ncols]
        x_ticks = []
        x_labels = []

        for ds in datasets_sorted:
            vals = avg_data.get(ds, {}).get(q, {})
            pg_full  = vals.get("pg")
            pg_ttfr  = vals.get("pg_ttfr")
            neo_full = vals.get("neo4j")
            neo_ttfr = vals.get("neo4j_ttfr")

            if pg_full is None and neo_full is None:
                continue

            cx = len(x_ticks)
            x_ticks.append(cx)
            users = users_by_dataset.get(ds, 0)
            x_labels.append(f"{users//1000}k" if users >= 1000 else str(users))

            for offset, val, key in [
                (bar_positions[0], pg_full,  "pg_full"),
                (bar_positions[1], pg_ttfr,  "pg_ttfr"),
                (bar_positions[2], neo_full, "neo_full"),
                (bar_positions[3], neo_ttfr, "neo_ttfr"),
            ]:
                if val is not None and val > 0:
                    ax.bar(cx + offset, val * 1000, bar_w,
                           color=bar_colors[key], alpha=0.9, edgecolor="white")

        ax.set_xticks(range(len(x_ticks)))
        ax.set_xticklabels(x_labels, fontsize=8)
        ax.set_xlabel("Размер датасета", fontsize=9)
        ax.set_ylabel("Время (мс, лог-шкала)", fontsize=9)
        ax.set_title(QUERY_LABELS.get(q, q), fontsize=10, fontweight="bold")
        ax.set_yscale("log")
        ax.grid(axis="y", alpha=0.3, which="both")

    # Гасим лишние оси, если сетка получилась не квадратной
    for k in range(n_queries, nrows * ncols):
        axes[k // ncols][k % ncols].set_visible(False)

    patches = [mpatches.Patch(color=bar_colors[k], label=bar_labels[k])
               for k in ("pg_full", "pg_ttfr", "neo_full", "neo_ttfr")]
    fig.legend(handles=patches, loc="lower center", ncol=4, fontsize=9,
               bbox_to_anchor=(0.5, -0.02), framealpha=0.9)

    fig.suptitle(
        f"Compute (TTFR) vs Полное время — категория: {category_label}\n"
        f"Разница между тёмным (full) и светлым (TTFR) баром — время возврата (передача клиенту)",
        fontsize=12, fontweight="bold"
    )
    plt.tight_layout(rect=[0, 0.04, 1, 0.96])
    path = CHARTS_DIR / filename
    plt.savefig(path, dpi=150, bbox_inches="tight")
    plt.close()
    print(f"  ✅ {path.name}")
    return path


def plot_compute_vs_return_all_categories(avg_data, users_by_dataset):
    """
    Для каждой из 4 категорий запросов рисуем отдельный PNG:
    compute_vs_return_transactional.png
    compute_vs_return_analytical.png
    compute_vs_return_deep_graph.png
    compute_vs_return_neo4j_advantage.png
    """
    category_meta = [
        ("transactional",   "Транзакционные (1-2 hop)",
         "compute_vs_return_transactional.png"),
        ("analytical",      "Аналитические (full-scan)",
         "compute_vs_return_analytical.png"),
        ("deep_graph",      "Deep Graph (3+ hop, паттерны)",
         "compute_vs_return_deep_graph.png"),
        ("neo4j_advantage", "Neo4j Advantage (BFS 5-hop, плотность, двойной BFS)",
         "compute_vs_return_neo4j_advantage.png"),
    ]
    for cat_key, cat_label, filename in category_meta:
        _plot_compute_vs_return_for_category(
            avg_data, users_by_dataset, cat_key, cat_label, filename
        )


# ─── Chart 6c: Transfer share heatmap ────────────────────────────────────────

def plot_transfer_share_heatmap(avg_data, users_by_dataset):
    """
    Heatmap: доля времени передачи = (full − TTFR) / full, в процентах.
    Показывает, где узкое место — вычисление (≈0%) или передача (→100%).
    Две панели: PostgreSQL и Neo4j.
    """
    datasets_sorted = sorted(
        [d for d in avg_data if d in users_by_dataset],
        key=lambda d: users_by_dataset[d]
    )
    all_queries = []
    for cat in ("transactional", "analytical", "deep_graph", "neo4j_advantage"):
        all_queries.extend(QUERY_CATEGORIES[cat])

    # Отфильтровываем запросы, для которых нигде нет TTFR данных вообще
    def has_ttfr(q, db_full, db_ttfr):
        return any(
            avg_data.get(ds, {}).get(q, {}).get(db_full) is not None
            and avg_data.get(ds, {}).get(q, {}).get(db_ttfr) is not None
            for ds in datasets_sorted
        )

    pg_queries  = [q for q in all_queries if has_ttfr(q, "pg",    "pg_ttfr")]
    neo_queries = [q for q in all_queries if has_ttfr(q, "neo4j", "neo4j_ttfr")]

    if not pg_queries and not neo_queries:
        print("  ⚠️  transfer_share: нет данных TTFR ни для одной БД")
        return None

    def build_matrix(queries, db_full, db_ttfr):
        matrix = np.full((len(queries), len(datasets_sorted)), np.nan)
        for i, q in enumerate(queries):
            for j, ds in enumerate(datasets_sorted):
                vals = avg_data.get(ds, {}).get(q, {})
                full = vals.get(db_full)
                ttfr = vals.get(db_ttfr)
                if full and ttfr and full > 0:
                    share = max(0.0, min(1.0, (full - ttfr) / full))
                    matrix[i, j] = share * 100.0
        return matrix

    pg_matrix  = build_matrix(pg_queries,  "pg",    "pg_ttfr")
    neo_matrix = build_matrix(neo_queries, "neo4j", "neo4j_ttfr")

    fig, axes = plt.subplots(1, 2, figsize=(16, max(6, 0.35 * max(len(pg_queries), len(neo_queries)) + 2)))

    for ax, matrix, queries, title in [
        (axes[0], pg_matrix,  pg_queries,  "PostgreSQL"),
        (axes[1], neo_matrix, neo_queries, "Neo4j"),
    ]:
        if matrix.size == 0:
            ax.text(0.5, 0.5, "нет данных", ha="center", va="center",
                    transform=ax.transAxes, fontsize=12)
            ax.set_title(title, fontsize=12, fontweight="bold")
            ax.axis("off")
            continue

        im = ax.imshow(matrix, cmap="YlOrRd", aspect="auto", vmin=0, vmax=100)
        ax.set_xticks(range(len(datasets_sorted)))
        ax.set_xticklabels(
            [f"{users_by_dataset[d]//1000}k" for d in datasets_sorted],
            fontsize=9
        )
        ax.set_yticks(range(len(queries)))
        ax.set_yticklabels([QUERY_LABELS.get(q, q) for q in queries], fontsize=8)
        ax.set_title(f"{title} — доля времени передачи (%)",
                     fontsize=12, fontweight="bold")

        # Подписи в ячейках
        for i in range(matrix.shape[0]):
            for j in range(matrix.shape[1]):
                v = matrix[i, j]
                if not np.isnan(v):
                    color = "white" if v > 55 else "black"
                    ax.text(j, i, f"{v:.0f}%", ha="center", va="center",
                            color=color, fontsize=8)

        cbar = plt.colorbar(im, ax=ax, fraction=0.04)
        cbar.set_label("% времени на передачу", fontsize=9)

    fig.suptitle(
        "Доля времени возврата результата: (full − compute) / full\n"
        "0% — узкое место в вычислении; 100% — узкое место в передаче",
        fontsize=13, fontweight="bold"
    )
    plt.tight_layout(rect=[0, 0, 1, 0.94])
    path = CHARTS_DIR / "transfer_share_heatmap.png"
    plt.savefig(path, dpi=150, bbox_inches="tight")
    plt.close()
    print(f"  ✅ {path.name}")
    return path


# ─── Chart 6d: Scaling (compute vs full) per category ────────────────────────

def plot_scaling_compute_vs_return(avg_data, users_by_dataset):
    """
    Линейные графики: X = размер датасета (пользователей), Y = время (мс, лог).
    Для каждого запроса — 4 линии:
      • PG full       (сплошная, PG_COLOR)
      • PG TTFR       (пунктирная, PG_COLOR)
      • Neo4j full    (сплошная, NEO_COLOR)
      • Neo4j TTFR    (пунктирная, NEO_COLOR)

    Один PNG на каждую категорию, subplots — запросы этой категории.
    """
    datasets_sorted = sorted(
        [d for d in avg_data if d in users_by_dataset],
        key=lambda d: users_by_dataset[d]
    )
    if not datasets_sorted:
        print("  ⚠️  scaling_compute_vs_return: нет данных")
        return

    category_meta = [
        ("transactional",   "Транзакционные (1-2 hop)"),
        ("analytical",      "Аналитические"),
        ("deep_graph",      "Deep Graph (3+ hop)"),
        ("neo4j_advantage", "Neo4j Advantage"),
    ]

    for cat_key, cat_label in category_meta:
        queries = QUERY_CATEGORIES[cat_key]
        active_queries = [
            q for q in queries
            if any(
                avg_data.get(ds, {}).get(q, {}).get("pg") is not None
                or avg_data.get(ds, {}).get(q, {}).get("neo4j") is not None
                for ds in datasets_sorted
            )
        ]
        if not active_queries:
            continue

        n = len(active_queries)
        ncols = min(n, 3)
        nrows = (n + ncols - 1) // ncols

        fig, axes = plt.subplots(nrows, ncols,
                                 figsize=(5.5 * ncols, 4.5 * nrows),
                                 squeeze=False)

        for idx, q in enumerate(active_queries):
            ax = axes[idx // ncols][idx % ncols]
            xs = [users_by_dataset[d] for d in datasets_sorted]

            pg_full   = [avg_data.get(ds, {}).get(q, {}).get("pg")         for ds in datasets_sorted]
            pg_ttfr   = [avg_data.get(ds, {}).get(q, {}).get("pg_ttfr")    for ds in datasets_sorted]
            neo_full  = [avg_data.get(ds, {}).get(q, {}).get("neo4j")      for ds in datasets_sorted]
            neo_ttfr  = [avg_data.get(ds, {}).get(q, {}).get("neo4j_ttfr") for ds in datasets_sorted]

            def _plot_line(values, color, linestyle, label, marker):
                pts = [(x, v * 1000) for x, v in zip(xs, values) if v is not None and v > 0]
                if not pts:
                    return
                xx, yy = zip(*pts)
                ax.plot(xx, yy, color=color, linestyle=linestyle, linewidth=2,
                        marker=marker, markersize=6, label=label)

            _plot_line(pg_full,  PG_COLOR,  "-",  "PG full",        "o")
            _plot_line(pg_ttfr,  PG_COLOR,  "--", "PG compute",     "o")
            _plot_line(neo_full, NEO_COLOR, "-",  "Neo4j full",     "s")
            _plot_line(neo_ttfr, NEO_COLOR, "--", "Neo4j compute",  "s")

            ax.set_xscale("log")
            ax.set_yscale("log")
            ax.set_xlabel("Пользователей", fontsize=9)
            ax.set_ylabel("Время (мс)", fontsize=9)
            ax.set_title(QUERY_LABELS.get(q, q), fontsize=10, fontweight="bold")
            ax.grid(True, which="both", alpha=0.3)
            ax.legend(fontsize=8, loc="best")

        for k in range(n, nrows * ncols):
            axes[k // ncols][k % ncols].set_visible(False)

        fig.suptitle(
            f"Масштабирование: compute (пунктир) vs full (сплошная) — {cat_label}",
            fontsize=13, fontweight="bold"
        )
        plt.tight_layout(rect=[0, 0, 1, 0.96])
        path = CHARTS_DIR / f"scaling_compute_vs_return_{cat_key}.png"
        plt.savefig(path, dpi=150, bbox_inches="tight")
        plt.close()
        print(f"  ✅ {path.name}")


# ─── Chart 7: Neo4j-advantage category summary ───────────────────────────────

def plot_neo4j_advantage_summary(avg_data, users_by_dataset):
    """
    Side-by-side bar chart: PG vs Neo4j for neo4j-advantage queries
    grouped by dataset size. Shows how Neo4j advantage grows with scale.
    """
    queries = QUERY_CATEGORIES["neo4j_advantage"]
    datasets_sorted = sorted(
        [d for d in avg_data if d in users_by_dataset],
        key=lambda d: users_by_dataset[d]
    )

    # Collect speedup ratio per query per dataset
    speedup_matrix = {}
    for q in queries:
        speedup_matrix[q] = []
        for ds in datasets_sorted:
            vals = avg_data.get(ds, {}).get(q, {})
            pg, neo = vals.get("pg"), vals.get("neo4j")
            if pg and neo and neo > 0:
                speedup_matrix[q].append((ds, pg / neo))
            else:
                speedup_matrix[q].append((ds, None))

    active_queries = [q for q in queries if any(v is not None for _, v in speedup_matrix[q])]
    if not active_queries:
        return

    fig, ax = plt.subplots(figsize=(14, 6))

    n_ds = len(datasets_sorted)
    n_q  = len(active_queries)
    group_width = 0.8
    bar_w = group_width / n_q
    palette = ["#8E44AD", "#C0392B", "#E67E22", "#27AE60"]

    for qi, q in enumerate(active_queries):
        xs, ys = [], []
        for di, ds in enumerate(datasets_sorted):
            _, ratio = speedup_matrix[q][di]
            if ratio is not None:
                offset = (qi - n_q / 2 + 0.5) * bar_w
                xs.append(di + offset)
                ys.append(ratio)

        color = palette[qi % len(palette)]
        ax.bar(xs, ys, bar_w, label=QUERY_LABELS.get(q, q),
               color=color, alpha=0.85, edgecolor="white")

    ax.axhline(1.0, color="black", linewidth=1.5, linestyle="--", alpha=0.7, label="Паритет (1.0x)")
    ax.set_xticks(range(n_ds))
    ax.set_xticklabels(
        [f"{ds}\n({users_by_dataset.get(ds, 0)//1000}k)" for ds in datasets_sorted],
        fontsize=9
    )
    ax.set_xlabel("Датасет", fontsize=10)
    ax.set_ylabel("PG_time / Neo4j_time (>1 = Neo4j быстрее)", fontsize=10)
    ax.set_title(
        "Neo4j Advantage Queries: коэффициент ускорения по размеру датасета\n"
        "(значения >1 означают, что Neo4j быстрее PostgreSQL)",
        fontsize=12, fontweight="bold"
    )
    ax.legend(fontsize=9, loc="upper left")
    ax.grid(axis="y", alpha=0.3)
    ax.set_ylim(bottom=0)

    plt.tight_layout()
    path = CHARTS_DIR / "neo4j_advantage_speedup.png"
    plt.savefig(path, dpi=150, bbox_inches="tight")
    plt.close()
    print(f"  ✅ {path.name}")
    return path


# ─── Text report ──────────────────────────────────────────────────────────────

def generate_text_report(avg_data, users_by_dataset, agg):
    lines = []
    sep = "=" * 78

    lines += [
        sep,
        "  АНАЛИЗ РЕЗУЛЬТАТОВ: PostgreSQL vs Neo4j",
        "  Бенчмарк социальной сети",
        sep, "",
    ]

    # ── 1. Диагноз причин отказа PostgreSQL при >200k пользователях ──────────
    lines += [
        "─── 1. ПРИЧИНЫ ОТКАЗА PostgreSQL НА БОЛЬШИХ ДАТАСЕТАХ ─────────────────────────",
        "",
        "  а) Запрос social_cities (O(E) full-scan JOIN):",
        "     При medium (100k user, 75 avg_friends ≈ 3.75M рёбер) выполняется ~2 с.",
        "     При large (250k user, 100 avg_friends ≈ 12.5M рёбер) ожидается ~6-8 с/итерацию.",
        "     Причина: JOIN friendships × users дважды без покрывающего индекса по (user_id,city).",
        "",
        "  б) friends_of_friends / friend_recommendations (экспоненциальный рост результата):",
        "     При 100k users / 75 avg_friends → 7000+ строк на вызов.",
        "     При 250k / 100 avg_friends → 30-60k строк на вызов.",
        "     Итерация по курсору в Python добавляет значительный network+Python overhead.",
        "",
        "  в) shortest_path (рекурсивный CTE BFS):",
        "     Граф с высокой связностью (avg_degree≥75) приводит к взрывному росту",
        "     промежуточных строк CTE. Уже на medium > 50k рёбер/итерация BFS.",
        "     Поэтому shortest_path закомментирован для medium+ в конфигурации.",
        "",
        "  г) Отсутствие statement_timeout:",
        "     Запросы без таймаута могут висеть бесконечно, исчерпывая memory/соединение.",
        "     ИСПРАВЛЕНО: добавлен SET LOCAL statement_timeout per query.",
        "",
        "  д) Режим count_only (новый):",
        "     Теперь можно измерить только время вычисления (без передачи строк клиенту),",
        "     запустив: python benchmark_runner.py ... --count-only",
        "",
    ]

    # ── 2. Статистика побед ──────────────────────────────────────────────────
    pg_wins_total = neo_wins_total = ties_total = 0
    cat_stats = {}

    for cat, queries in QUERY_CATEGORIES.items():
        pg_w = neo_w = tie = 0
        ratios_all = []
        for q in queries:
            for ds in avg_data:
                vals = avg_data[ds].get(q, {})
                pg, neo = vals.get("pg"), vals.get("neo4j")
                if pg and neo and neo > 0:
                    r = pg / neo
                    ratios_all.append(r)
                    if r > 1.05: neo_w += 1; neo_wins_total += 1
                    elif r < 0.95: pg_w += 1; pg_wins_total += 1
                    else: tie += 1; ties_total += 1
        cat_stats[cat] = {
            "pg_wins": pg_w, "neo_wins": neo_w, "ties": tie,
            "median_ratio": statistics.median(ratios_all) if ratios_all else None
        }

    lines += [
        "─── 2. СТАТИСТИКА ПОБЕД ────────────────────────────────────────────────────────",
        "",
    ]
    cat_labels_ru = {
        "transactional":  "Транзакционные (1-2 hop)",
        "analytical":     "Аналитические (full-scan)",
        "deep_graph":     "Deep Graph (3+ hop, паттерны)",
        "neo4j_advantage":"Neo4j Advantage (BFS 5-hop, плотность, двойной BFS)",
    }
    for cat in ["transactional", "analytical", "deep_graph", "neo4j_advantage"]:
        st = cat_stats.get(cat, {})
        if not st:
            continue
        total = st["pg_wins"] + st["neo_wins"] + st["ties"]
        med = st.get("median_ratio")
        winner = ("Neo4j" if (med or 0) > 1.05 else
                  "PostgreSQL" if (med or 0) < 0.95 else "Паритет")
        lines.append(f"  {cat_labels_ru[cat]}:")
        lines.append(f"    • Neo4j быстрее: {st['neo_wins']}/{total}")
        lines.append(f"    • PG быстрее:    {st['pg_wins']}/{total}")
        if med is not None:
            lines.append(f"    • Медианное соотношение PG/Neo4j: {med:.2f}x")
        lines.append(f"    • ИТОГ: {winner} выигрывает эту категорию")
        lines.append("")

    lines += [
        f"  Глобально: Neo4j {neo_wins_total} / PG {pg_wins_total} / Паритет {ties_total}",
        "",
    ]

    # ── 3. Детальный анализ по запросам ──────────────────────────────────────
    lines += [
        "─── 3. ДЕТАЛЬНЫЙ АНАЛИЗ ПО ЗАПРОСАМ ───────────────────────────────────────────",
        "",
    ]
    all_queries = sorted({q for ds in avg_data.values() for q in ds})
    datasets_by_size = sorted(set(users_by_dataset.keys()), key=lambda d: users_by_dataset[d])

    for q in all_queries:
        ratios = []
        for ds in datasets_by_size:
            vals = avg_data.get(ds, {}).get(q, {})
            pg, neo = vals.get("pg"), vals.get("neo4j")
            if pg and neo and neo > 0:
                ratios.append((users_by_dataset[ds], pg, neo, pg / neo))

        if not ratios:
            continue

        label = QUERY_LABELS.get(q, q)
        med_ratio = statistics.median([r[3] for r in ratios])
        winner = "Neo4j" if med_ratio > 1.05 else ("PostgreSQL" if med_ratio < 0.95 else "Паритет")

        lines.append(f"  ▶  {label}  ({q})")
        lines.append(f"     Победитель: {winner}  |  медианное соотношение: {med_ratio:.2f}x")
        lines.append(f"     {'Пользователей':>12}  {'PG (мс)':>10}  {'Neo4j (мс)':>12}  {'Ratio':>8}")
        lines.append(f"     {'-'*12}  {'-'*10}  {'-'*12}  {'-'*8}")
        for users, pg, neo, ratio in ratios:
            pg_ms  = pg  * 1000
            neo_ms = neo * 1000
            trend = "← Neo4j" if ratio > 1.05 else ("← PG" if ratio < 0.95 else "~")
            lines.append(
                f"     {users:>12,}  {pg_ms:>10.1f}  {neo_ms:>12.1f}  {ratio:>8.2f}x  {trend}"
            )
        lines.append("")

    # ── 4. Рекомендации ──────────────────────────────────────────────────────
    # ── 4. Neo4j-advantage TTFR analysis ─────────────────────────────────────
    lines += [
        "─── 4. NEO4J ADVANTAGE — TTFR АНАЛИЗ ──────────────────────────────────────────",
        "",
        "  TTFR (Time To First Result) — время до вычисления первой строки результата:",
        "  • Neo4j TTFR = result_available_after из ResultSummary (server-side, мс).",
        "    Это чистое compute-время на сервере — сетевой overhead ИСКЛЮЧЁН.",
        "  • PG TTFR    = время Python от execute() до fetchone().",
        "    Включает execute+plan+first_fetch — ближайший аналог server-side TTFR.",
        "",
        "  Запросы категории neo4j_advantage спроектированы для демонстрации",
        "  преимущества Neo4j за счёт нативного BFS (index-free adjacency):",
        "",
        "  bfs_5hop (BFS 5 уровней):",
        "    PG: рекурсивный CTE — O(fanout^5) промежуточных строк с JOIN на каждом уровне.",
        "    Neo4j: pointer-chasing BFS — O(V+E) без материализации временных таблиц.",
        "",
        "  path_count_3hop (пути длиной ровно 3):",
        "    PG: тройной self-JOIN friendships с условиями дедупликации.",
        "    Neo4j: паттерн *3 — шаблонный поиск без промежуточной аккумуляции.",
        "",
        "  ego_density (плотность эго-сети):",
        "    PG: self-JOIN k² пар друзей + EXISTS в friendships — O(k²) на большом k.",
        "    Neo4j: паттерн (u)-(a)-(b)-(u) — adjacency traversal без декартова произведения.",
        "",
        "  mutual_reachable_3hop (двойной BFS):",
        "    PG: два независимых рекурсивных CTE + JOIN для пересечения — двойной overhead.",
        "    Neo4j: два path-pattern + нативное пересечение коллекций.",
        "",
    ]

    # Вставляем статистику по neo4j_advantage если есть данные
    adv_ratios = []
    for q in QUERY_CATEGORIES["neo4j_advantage"]:
        for ds in avg_data:
            vals = avg_data[ds].get(q, {})
            pg, neo = vals.get("pg"), vals.get("neo4j")
            if pg and neo and neo > 0:
                adv_ratios.append((q, ds, pg / neo))

    if adv_ratios:
        lines.append("  Статистика ускорения Neo4j vs PG (neo4j_advantage):")
        by_query = defaultdict(list)
        for q, ds, r in adv_ratios:
            by_query[q].append(r)
        for q, ratios in by_query.items():
            med = statistics.median(ratios)
            winner = "Neo4j" if med > 1.05 else ("PG" if med < 0.95 else "~")
            lines.append(f"    {QUERY_LABELS.get(q, q)}: медиана {med:.2f}x  [{winner}]")
        lines.append("")

    lines += [
        "─── 5. РЕКОМЕНДАЦИИ ────────────────────────────────────────────────────────────",
        "",
        "  Используйте PostgreSQL когда:",
        "  • Задачи транзакционные (1-hop, агрегаты)",
        "  • Размер графа ≤ 50k пользователей",
        "  • Запросы преимущественно реляционные (JOIN, GROUP BY)",
        "  • Требуется ACID, строгая консистентность",
        "  • Аналитика типа cohort/time-series (особенно с хорошими индексами)",
        "",
        "  Используйте Neo4j когда:",
        "  • Нужны многоуровневые обходы (3+ hop)",
        "  • BFS на 5+ уровнях (bfs_5hop: Neo4j в разы быстрее уже на 50k узлах)",
        "  • Поиск паттернов: треугольники, циклы, подграфы",
        "  • Shortest path / BFS на больших графах (> 100k узлов)",
        "  • Граф плотный (avg_degree > 30-50)",
        "  • Рекомендательные системы с глубоким анализом связей",
        "",
        "  Точка пересечения (где Neo4j начинает выигрывать):",
        "  • Транзакционные: ~50k-100k пользователей (зависит от плотности)",
        "  • Deep graph / neo4j-advantage: Neo4j быстрее уже при 5k-20k",
        "  • Аналитика: PostgreSQL обычно лучше за счёт оптимизатора и индексов",
        "",
        "  Ключевые улучшения применённые в этой версии:",
        "  ✓ Убран PROFILE из Neo4j запросов (устранён лишний overhead)",
        "  ✓ Добавлены deep-graph задачи (triangle_count, 3-hop traversal,",
        "    shortest_path_length, jaccard_similarity)",
        "  ✓ Добавлены neo4j-advantage задачи (bfs_5hop, path_count_3hop,",
        "    ego_density, mutual_reachable_3hop)",
        "  ✓ Двойной хронометраж: full time + TTFR (Time To First Result)",
        "    — позволяет отделить compute от transfer overhead",
        "  ✓ Добавлен режим --count-only (compute time без transfer overhead)",
        "  ✓ statement_timeout для PG (предотвращение зависаний)",
        "  ✓ Graceful error handling (таймаут → продолжаем, не останавливаем бенчмарк)",
        "",
        sep,
    ]

    report_path = BASE_DIR / "results" / "analysis_report.txt"
    report_path.parent.mkdir(parents=True, exist_ok=True)
    with open(report_path, "w", encoding="utf-8") as f:
        f.write("\n".join(lines))

    for line in lines:
        print(line)

    return report_path


# ─── Main ─────────────────────────────────────────────────────────────────────

def main():
    print("📂 Загрузка результатов бенчмарков...")
    records = load_all_results()

    if not records:
        print("❌ Файлы результатов не найдены в results/varied/")
        print("   Запустите тесты командой: make test-small (или python scripts/dataset_manager.py small)")
        return

    print(f"   Найдено {len(records)} файлов результатов")
    agg, users_map = aggregate_records(records)
    avg_data, users_by_dataset = average_across_folders(agg, users_map)

    print(f"\n📊 Генерация графиков в папку: {CHARTS_DIR}/")

    plot_heatmap(avg_data, users_by_dataset)
    plot_speedup_bars(avg_data, users_by_dataset)
    plot_scaling(agg, users_by_dataset)
    plot_category_summary(avg_data, users_by_dataset)
    plot_neo4j_advantage_summary(avg_data, users_by_dataset)
    plot_ttfr_comparison(avg_data, users_by_dataset)

    # Новые графики: compute (TTFR) vs полное время возврата
    print("\n📊 Генерация графиков compute-vs-return по всем категориям...")
    plot_compute_vs_return_all_categories(avg_data, users_by_dataset)
    plot_transfer_share_heatmap(avg_data, users_by_dataset)
    plot_scaling_compute_vs_return(avg_data, users_by_dataset)

    plot_dashboard(avg_data, users_by_dataset, agg)

    print("\n📝 Генерация текстового отчёта...")
    report_path = generate_text_report(avg_data, users_by_dataset, agg)
    print(f"\n✅ Отчёт сохранён: {report_path}")

    print(f"\n✅ Все графики сохранены в: {CHARTS_DIR}/")
    chart_files = sorted(CHARTS_DIR.glob("*.png"))
    for p in chart_files:
        print(f"   • {p.name}")


if __name__ == "__main__":
    main()
