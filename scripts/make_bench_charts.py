#!/usr/bin/env python3
import argparse
import sys
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")
import json
import re
from pathlib import Path
from collections import defaultdict
from datetime import datetime
import numpy as np
import matplotlib.pyplot as plt
import matplotlib
matplotlib.rcParams['font.family'] = 'DejaVu Sans'
from scipy.interpolate import PchipInterpolator

# Папки с данными
FOLDERS = ["poor", "medium", "rich"]
FOLDER_NAMES = ["3GB RAM, 1.5 CPU", "6GB RAM, 3 CPU", "28GB RAM, 6 CPU"]
CHARTS_DIR = Path("charts")
CHARTS_DIR.mkdir(exist_ok=True)
WRITE_THROUGHPUT_DIR = Path("results/write_throughput")
LOAD_METRICS_DIR = Path("results/varied/load_metrics")
TESTING_LOG_GLOB = "testing_varied_incremental_*.log"

DEFAULT_USER_COUNT = {
    "super-tiny": 5_000,
    "tiny": 10_000,
    "very-small": 20_000,
    "small": 50_000,
    "medium": 100_000,
    "large": 250_000,
    "x-large": 500_000,
}

# ── Показательные запросы для статьи ─────────────────────────────────────────
#
# Neo4j выигрывает (все три — разные классы задач):
#   shortest_path        — поиск пути между узлами (BFS/Dijkstra, ~400x)
#   bfs_5hop             — достижимость в радиусе 5 хопов (ширина обхода, ~12x)
#   mutual_reachable_3hop— пересечение зон достижимости двух узлов (~1.3x при 20k,
#                          растёт по мере увеличения графа)
#
# PostgreSQL выигрывает (три разных класса аналитики):
#   friends_of_friends   — 2-hop поиск соседей (JOIN по индексу, ~15x)
#   cohort_analysis      — когортный анализ за первый год (GROUP BY + даты, ~11x)
#   friend_recommendations— рекомендации друзей по числу общих (COUNT + ORDER BY, ~10x)
#
FEATURED_NEO4J = ["shortest_path_length", "bfs_5hop", "mutual_reachable_3hop"]
FEATURED_PG    = ["friends_of_friends", "friend_recommendations", "cohort_analysis"]
FEATURED_ALL   = FEATURED_NEO4J + FEATURED_PG

FEATURED_LABELS = {
    "shortest_path_length":   "shortest_path\n(длина пути)",
    "bfs_5hop":               "bfs_5hop\n(достижимость 5-hop)",
    "mutual_reachable_3hop":  "mutual_reachable\n(пересечение 3-hop)",
    "friends_of_friends":     "friends_of_friends\n(2-hop соседи)",
    "cohort_analysis":        "cohort_analysis\n(когорт. анализ)",
    "friend_recommendations": "friend_recs\n(рекомендации)",
}

QUERIES_ORDER = None
DBS = ["postgres", "neo4j"]

# Цвета для каждой папки и среднего
COLORS = {
    "poor_pg": "#FFB6C1",    # Светло-розовый для PostgreSQL poor
    "medium_pg": "#FF7F7F",  # Розовый для PostgreSQL medium  
    "rich_pg": "#FF4500",    # Ярко-оранжевый для PostgreSQL rich
    "avg_pg": "#8B0000",     # Темно-красный для PostgreSQL среднего
    
    "poor_neo": "#ADD8E6",   # Светло-голубой для Neo4j poor
    "medium_neo": "#87CEEB", # Голубой для Neo4j medium
    "rich_neo": "#1E90FF",   # Ярко-синий для Neo4j rich
    "avg_neo": "#00008B",    # Темно-синий для Neo4j среднего
}

def format_users(x):
    if x is None:
        return "N/A"
    if x >= 1_000_000:
        return f"{x/1_000_000:.1f}M"
    if x >= 1000:
        return f"{x/1000:.0f}k"
    return str(x)

def load_all_benchmarks(base_folder="results/varied"):
    all_data = {}
    all_user_counts = {}
    
    for folder in FOLDERS:
        folder_path = Path(base_folder) / folder
        files = list(folder_path.glob("results_*.json"))
        
        if not files:
            print(f"⚠️ В папке {folder_path} не найдены файлы результатов")
            continue
            
        data = []
        user_counts = {}
        
        for f in files:
            try:
                with open(f, "r", encoding="utf-8") as fp:
                    js = json.load(fp)
                
                dataset = js["metadata"]["dataset"]
                users = js["metadata"].get("users")
                
                data.append((dataset, js))
                
                if users is not None:
                    user_counts[dataset] = users
                else:
                    user_counts[dataset] = DEFAULT_USER_COUNT.get(dataset, 0)
                    
            except Exception as e:
                print(f"⚠️ Пропускаем поврежденный файл: {f} ({e})")
        
        if data:
            all_data[folder] = data
            all_user_counts[folder] = user_counts
            print(f"📁 Загружено {len(data)} файлов из {folder_path}")
    
    return all_data, all_user_counts


def load_latest_write_throughput(base_folder=WRITE_THROUGHPUT_DIR):
    """Загружает последний реальный write-throughput результат.

    Dry-run файлы намеренно пропускаются: они полезны для проверки CLI, но не
    содержат измерений ops/sec и не должны попадать на финальные графики.
    """
    base = Path(base_folder)
    if not base.exists():
        return None, None

    candidates = sorted(base.glob("*.json"), key=lambda p: p.stat().st_mtime, reverse=True)
    for path in candidates:
        try:
            with open(path, "r", encoding="utf-8") as fp:
                js = json.load(fp)
        except Exception as exc:
            print(f"⚠️ Пропускаем поврежденный throughput-файл: {path} ({exc})")
            continue

        metadata = js.get("metadata", {})
        if metadata.get("mode") != "write_throughput" or metadata.get("dry_run"):
            continue

        result_values = js.get("results", {}).values()
        if any(isinstance(v, dict) and "configs" in v for v in result_values):
            has_success = any(
                cfg_result.get("status") == "success"
                and cfg_result.get("postgres")
                and cfg_result.get("neo4j")
                for workload in js.get("results", {}).values()
                for cfg_result in workload.get("configs", {}).values()
            )
        else:
            has_success = any(
                cfg.get("status") == "success" and cfg.get("postgres") and cfg.get("neo4j")
                for cfg in js.get("results", {}).values()
            )
        if has_success:
            return path, js

    return None, None


def iter_write_throughput_rows(throughput_data):
    """Yields normalized write-throughput rows for old and multi-size schemas."""
    if not throughput_data:
        return

    metadata = throughput_data.get("metadata", {})
    results = throughput_data.get("results", {})
    if not results:
        return

    # New schema: results[workload_name] = {workload: ..., configs: {...}}
    if any(isinstance(v, dict) and "configs" in v for v in results.values()):
        for workload_name, workload_bucket in results.items():
            if not isinstance(workload_bucket, dict):
                continue
            workload = workload_bucket.get("workload", {})
            configs = workload_bucket.get("configs", {})
            for config, config_result in configs.items():
                if not isinstance(config_result, dict):
                    continue
                yield {
                    "workload_name": workload.get("name", workload_name),
                    "users": workload.get("users"),
                    "relationships": workload.get("relationships"),
                    "config": config,
                    "result": config_result,
                }
        return

    # Old schema: results[config] = result for one workload.
    for config, config_result in results.items():
        if not isinstance(config_result, dict):
            continue
        yield {
            "workload_name": "single",
            "users": metadata.get("users"),
            "relationships": metadata.get("relationships"),
            "config": config,
            "result": config_result,
        }


def load_bulk_load_metrics(base_folder=LOAD_METRICS_DIR):
    base = Path(base_folder)
    if not base.exists():
        return []

    entries = []
    for path in sorted(base.glob("load_*.json")):
        try:
            with open(path, "r", encoding="utf-8") as fp:
                js = json.load(fp)
        except Exception as exc:
            print(f"⚠️ Пропускаем поврежденный load-metrics файл: {path} ({exc})")
            continue

        size = path.stem.removeprefix("load_")
        pg = js.get("postgres", {})
        neo = js.get("neo4j", {})
        if not pg.get("success") or not neo.get("success"):
            continue
        if not pg.get("metrics") or not neo.get("metrics"):
            continue
        entries.append((size, path, js))

    entries.sort(key=lambda item: DEFAULT_USER_COUNT.get(item[0], 0))
    return entries


def load_dataset_totals_from_results(base_folder="results/varied"):
    """Берет фактические totals по пользователям/связям из result JSON."""
    totals = {}
    base = Path(base_folder)
    for config in FOLDERS:
        for path in (base / config).glob("results_*.json"):
            try:
                with open(path, "r", encoding="utf-8") as fp:
                    js = json.load(fp)
            except Exception:
                continue

            metadata = js.get("metadata", {})
            dataset = metadata.get("dataset")
            metrics = metadata.get("database_metrics", {}).get("postgres", {})
            users = metrics.get("users_count")
            relationships = metrics.get("friendships_count")
            if dataset and users and relationships:
                totals[dataset] = {
                    "users": int(users),
                    "relationships": int(relationships),
                }
    return totals


def recover_load_stages_from_latest_log(log_glob=TESTING_LOG_GLOB):
    """Восстанавливает wall-clock загрузку из старого dataset_manager лога.

    Старые прогоны не сохраняли stdout load_data.py в JSON. В логах менеджера
    остались только timestamp начала/конца загрузки, поэтому восстановление дает
    общий parallel load throughput, без разреза PostgreSQL vs Neo4j.
    """
    logs = sorted(Path(".").glob(log_glob), key=lambda p: p.stat().st_mtime, reverse=True)
    if not logs:
        return None, []

    totals = load_dataset_totals_from_results()
    if not totals:
        return logs[0], []

    starts = {}
    ends = {}
    ts_pattern = re.compile(r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2},\d{3})")
    start_pattern = re.compile(r"📥 Загрузка данных ([\w-]+) в базы данных")
    end_pattern = re.compile(r"✅ (?:загрузка|дозагрузка) данных ([\w-]+) завершена")
    for log_path in logs:
        starts = {}
        ends = {}
        for line in log_path.read_text(encoding="utf-8", errors="replace").splitlines():
            ts_match = ts_pattern.match(line)
            if not ts_match:
                continue
            timestamp = datetime.strptime(ts_match.group(1), "%Y-%m-%d %H:%M:%S,%f")

            start_match = start_pattern.search(line)
            if start_match:
                starts[start_match.group(1)] = timestamp
                continue

            end_match = end_pattern.search(line)
            if end_match:
                ends[end_match.group(1)] = timestamp

        entries = []
        previous_users = 0
        previous_relationships = 0
        for size in sorted(DEFAULT_USER_COUNT, key=lambda s: DEFAULT_USER_COUNT[s]):
            if size not in starts or size not in ends or size not in totals:
                continue
            seconds = (ends[size] - starts[size]).total_seconds()
            total_users = totals[size]["users"]
            total_relationships = totals[size]["relationships"]
            user_ops = total_users - previous_users
            relationship_ops = total_relationships - previous_relationships
            previous_users = total_users
            previous_relationships = total_relationships
            if seconds <= 0 or user_ops < 0 or relationship_ops < 0:
                continue
            entries.append({
                "size": size,
                "mode": "full" if len(entries) == 0 else "incremental",
                "users": user_ops,
                "relationships": relationship_ops,
                "seconds": seconds,
                "ops_per_second": (user_ops + relationship_ops) / seconds,
            })

        if entries:
            return log_path, entries

    return logs[0], []

def aggregate_by_dataset_folder(data_dict):
    agg = {}
    
    for folder, data in data_dict.items():
        folder_agg = defaultdict(lambda: defaultdict(lambda: defaultdict(list)))
        
        for dataset, js in data:
            for db in DBS:
                db_obj = js.get(db, {})
                if not isinstance(db_obj, dict):
                    continue
                for qname, qobj in db_obj.items():
                    if isinstance(qobj, dict) and "avg_time" in qobj:
                        val = qobj.get("avg_time")
                        if val is not None:
                            folder_agg[dataset][qname][db].append(float(val))
                        # Дополнительные метрики
                        for metric in ("compute_avg", "ttfr_avg"):
                            v = qobj.get(metric)
                            if v is not None:
                                folder_agg[dataset][f"{qname}::{metric}"][db].append(float(v))
                    elif isinstance(qobj, list):
                        vals = [float(x) for x in qobj if x is not None]
                        folder_agg[dataset][qname][db].extend(vals)
        
        agg[folder] = folder_agg
    
    return agg

def compute_means_by_folder(agg_dict, include_extra_metrics=True):
    """Вычисляет средние значения по датасетам в каждой папке.

    Если include_extra_metrics=False — пропускает составные ключи вида
    'qname::metric', оставляя только avg_time.
    """
    means = {}

    for folder, agg in agg_dict.items():
        folder_means = defaultdict(lambda: defaultdict(dict))

        for ds, queries in agg.items():
            for qname, dbs in queries.items():
                if not include_extra_metrics and "::" in qname:
                    continue
                for db in DBS:
                    vals = dbs.get(db, [])
                    folder_means[ds][qname][db] = (sum(vals) / len(vals)) if vals else None

        means[folder] = folder_means

    return means

def compute_average_across_folders(means_dict, user_counts_dict, include_extra_metrics=False):
    """Усредняет means_dict по папкам.

    include_extra_metrics=False (по умолчанию): пропускает ключи вида 'qname::metric',
    чтобы average_means содержал только avg_time — совместимость с остальными функциями.
    """
    all_datasets = set()
    for folder in FOLDERS:
        if folder in means_dict:
            all_datasets.update(means_dict[folder].keys())

    all_queries = set()
    for folder in FOLDERS:
        if folder in means_dict:
            for ds in means_dict[folder]:
                for key in means_dict[folder][ds]:
                    if include_extra_metrics or "::" not in key:
                        all_queries.add(key)

    average_means = defaultdict(lambda: defaultdict(dict))

    for ds in all_datasets:
        for query in all_queries:
            for db in DBS:
                values = []

                for folder in FOLDERS:
                    if (folder in means_dict
                            and ds in means_dict[folder]
                            and query in means_dict[folder][ds]
                            and db in means_dict[folder][ds][query]
                            and means_dict[folder][ds][query][db] is not None):
                        values.append(means_dict[folder][ds][query][db])

                if values:
                    average_means[ds][query][db] = sum(values) / len(values)

    return average_means

def get_common_user_counts(user_counts_dict):
    common_user_counts = {}
    
    for folder in FOLDERS:
        if folder in user_counts_dict:
            for dataset, users in user_counts_dict[folder].items():
                if dataset not in common_user_counts:
                    common_user_counts[dataset] = users
    
    for dataset, users in DEFAULT_USER_COUNT.items():
        if dataset not in common_user_counts:
            common_user_counts[dataset] = users
    
    return common_user_counts

def find_crossings_and_stats(points, dense=2000):
    out = {"crossings": [], "initial": None, "final": None, 
           "max_rel_pct": None, "winner_at_max": None, "x_at_max": None}
    
    if len(points) < 2:
        return out
    
    xs = np.array([p[0] for p in points], dtype=float)
    pg = np.array([p[1] for p in points], dtype=float)
    neo = np.array([p[2] for p in points], dtype=float)
    
    mask = np.isfinite(xs) & np.isfinite(pg) & np.isfinite(neo)
    xs = xs[mask]; pg = pg[mask]; neo = neo[mask]
    
    if len(xs) < 2:
        return out
    
    try:
        pg_ip = PchipInterpolator(xs, pg)
        neo_ip = PchipInterpolator(xs, neo)
    except Exception:
        return out
    
    xs_dense = np.logspace(np.log10(xs.min()), np.log10(xs.max()), dense)
    pg_dense = pg_ip(xs_dense)
    neo_dense = neo_ip(xs_dense)
    
    diff = pg_dense - neo_dense
    s = np.sign(diff)
    changes = np.where(np.diff(s) != 0)[0]
    
    crossings = []
    for idx in changes:
        x0, x1 = xs_dense[idx], xs_dense[idx+1]
        d0, d1 = diff[idx], diff[idx+1]
        root = (x0 + x1) / 2.0 if (d1 - d0) == 0 else x0 - d0 * (x1 - x0) / (d1 - d0)
        crossings.append(root)
    
    nz = np.where(np.isclose(diff, 0.0, atol=1e-12))[0]
    for i in nz:
        crossings.append(xs_dense[i])
    
    # Только пересечения ВНУТРИ фактического диапазона данных (не экстраполяция)
    x_data_min, x_data_max = xs.min(), xs.max()
    crossings = [c for c in sorted(set(crossings)) if x_data_min <= c <= x_data_max]
    out["crossings"] = crossings
    out["data_range"] = (float(x_data_min), float(x_data_max))
    out["initial"] = "pg" if diff[0] < 0 else ("neo" if diff[0] > 0 else "equal")
    out["final"] = "pg" if diff[-1] < 0 else ("neo" if diff[-1] > 0 else "equal")

    rels = np.abs(pg_dense - neo_dense) / np.maximum(pg_dense, neo_dense) * 100.0
    if np.any(np.isfinite(rels)):
        mi = int(np.nanargmax(rels))
        out["max_rel_pct"] = float(rels[mi])
        out["winner_at_max"] = "pg" if pg_dense[mi] < neo_dense[mi] else "neo"
        out["x_at_max"] = float(xs_dense[mi])

    return out


def estimate_log_linear_crossover(points):
    """Грубая оценка crossover по линии ratio=PG/Neo4j от log(users).

    Используется только как подсказка о тренде за пределами измеренного диапазона,
    не как доказанный результат.
    """
    if len(points) < 3:
        return None

    xs = np.array([p[0] for p in points], dtype=float)
    pg = np.array([p[1] for p in points], dtype=float)
    neo = np.array([p[2] for p in points], dtype=float)
    mask = (xs > 0) & (pg > 0) & (neo > 0) & np.isfinite(xs) & np.isfinite(pg) & np.isfinite(neo)
    xs = xs[mask]
    ratios = (pg[mask] / neo[mask])
    if len(xs) < 3 or ratios[-1] >= 1.0:
        return None

    log_x = np.log(xs)
    slope, intercept = np.polyfit(log_x, ratios, 1)
    if slope <= 0:
        return None

    crossover = float(np.exp((1.0 - intercept) / slope))
    if not np.isfinite(crossover) or crossover <= xs.max():
        return None

    return crossover

def analyze_and_summarize(average_means, common_user_counts):
    datasets_sorted = sorted(common_user_counts.keys(), 
                           key=lambda d: common_user_counts.get(d, 0))
    
    queries = set()
    for ds in average_means:
        queries.update(average_means[ds].keys())
    
    queries = sorted(queries)
    analysis = {}
    lines = []
    
    for q in queries:
        avg_points = []
        for ds in datasets_sorted:
            if ds in average_means and q in average_means[ds]:
                pg = average_means[ds][q].get("postgres")
                neo = average_means[ds][q].get("neo4j")
                if pg is not None and neo is not None:
                    avg_points.append((common_user_counts.get(ds, 0), float(pg), float(neo)))
        
        if not avg_points or len(avg_points) < 2:
            lines.append(f"{q}: недостаточно данных для анализа ({len(avg_points) if avg_points else 0} точек)")
            analysis[q] = {}
            continue
        
        stats = find_crossings_and_stats(avg_points)
        crossings = stats["crossings"]
        critical = crossings[0] if crossings else None
        
        init = {"pg": "PostgreSQL", "neo": "Neo4j", "equal": "равны"}.get(stats.get("initial"), "?")
        fin = {"pg": "PostgreSQL", "neo": "Neo4j", "equal": "равны"}.get(stats.get("final"), "?")
        crit_label = format_users(int(round(critical))) if critical else "нет"
        
        max_rel = stats.get("max_rel_pct")
        who_max = stats.get("winner_at_max")
        x_max = stats.get("x_at_max")
        
        if max_rel is not None:
            max_label = (
                f"{max_rel:.1f}% — преимущество "
                f"{'PostgreSQL' if who_max=='pg' else 'Neo4j'} "
                f"на размере {format_users(int(round(x_max)))}"
            )
        else:
            max_label = "нет"
        
        line = (
            f"\n▶ {q}\n"
            f"   • Стартовое лидерство: {init}\n"
            f"   • Итоговое лидерство:  {fin}\n"
            f"   • Точка смены лидера:  {crit_label}\n"
            f"   • Максимальный разрыв: {max_label}\n"
        )
        lines.append(line)
        
        analysis[q] = {
            "avg_points": avg_points,
            "critical": critical,
            "max_rel_pct": max_rel,
            "winner_at_max": who_max,
            "x_at_max": x_max,
            "initial": stats.get("initial"),
            "final": stats.get("final")
        }
    
    # Классификация запросов по победителю — для честного итогового вывода
    pg_always, neo_always, has_crossover, pg_converging, insufficient = [], [], [], [], []
    for q, v in analysis.items():
        if not v:
            insufficient.append(q)
        elif v.get("crossings"):
            has_crossover.append(q)
        elif v.get("initial") == "neo" and v.get("final") == "neo":
            neo_always.append(q)
        elif v.get("initial") == "pg" and v.get("final") == "pg":
            points = v.get("avg_points", [])
            ratios = [pg / neo for _, pg, neo in points if neo and neo > 0]
            projected = estimate_log_linear_crossover(points)
            if len(ratios) >= 3 and ratios[-1] > ratios[0] * 1.5 and projected is not None:
                v["projected_crossover"] = projected
                pg_converging.append(q)
            else:
                pg_always.append(q)
        else:
            has_crossover.append(q)

    print("\n" + "="*80)
    print("           АНАЛИЗ РЕЗУЛЬТАТОВ (СРЕДНЕЕ ПО ВСЕМ КОНФИГУРАЦИЯМ)")
    print("="*80 + "\n")

    for l in lines:
        print(l)

    print("\n" + "="*80)
    print("ИТОГОВАЯ КЛАССИФИКАЦИЯ (в пределах измеренного диапазона данных):\n")

    if neo_always:
        print(f"  Neo4j стабильно быстрее ({len(neo_always)} запросов):")
        for q in sorted(neo_always):
            v = analysis[q]
            mp = v.get("max_rel_pct", 0)
            print(f"    • {q}  (макс. преимущество {mp:.0f}%)")

    if pg_always:
        print(f"\n  PostgreSQL стабильно быстрее ({len(pg_always)} запросов):")
        for q in sorted(pg_always):
            v = analysis[q]
            mp = v.get("max_rel_pct", 0)
            print(f"    • {q}  (макс. преимущество {mp:.0f}%)")

    if pg_converging:
        print(f"\n  PostgreSQL быстрее в измеренном диапазоне, но разрыв сокращается ({len(pg_converging)} запросов):")
        for q in sorted(pg_converging):
            v = analysis[q]
            projected = v.get("projected_crossover")
            note = f", грубая экстраполяция crossover ~{format_users(int(round(projected)))}" if projected else ""
            print(f"    • {q}{note}")

    if has_crossover:
        print(f"\n  Смена лидера в диапазоне данных ({len(has_crossover)} запросов):")
        for q in sorted(has_crossover):
            v = analysis[q]
            c = v.get("critical")
            print(f"    • {q}  (точка смены: {format_users(int(round(c))) if c else 'нет данных'})")

    if insufficient:
        print(f"\n  Недостаточно данных: {', '.join(sorted(insufficient))}")

    print(
        "\n  ПРИМЕЧАНИЕ: Выводы действительны только в пределах измеренного диапазона.\n"
        "  Экстраполяция на большие датасеты требует дополнительных измерений."
    )
    print("="*80 + "\n")
    
    return analysis

def plot_single_chart(means_dict, average_means, common_user_counts, query, ax):
    """
    Рисует все 8 линий на одном графике:
    - PostgreSQL: poor, medium, rich, average
    - Neo4j: poor, medium, rich, average
    """
    datasets_sorted = sorted(common_user_counts.keys(), 
                           key=lambda d: common_user_counts.get(d, 0))
    
    # PostgreSQL линии (сплошные)
    for folder_idx, folder in enumerate(FOLDERS):
        if folder not in means_dict:
            continue
        
        x_pg, y_pg = [], []
        for ds in datasets_sorted:
            if (ds in means_dict[folder] and 
                query in means_dict[folder][ds] and 
                "postgres" in means_dict[folder][ds][query]):
                val = means_dict[folder][ds][query]["postgres"]
                if val is not None:
                    x_pg.append(common_user_counts.get(ds, 0))
                    y_pg.append(val)
        
        if len(x_pg) >= 2:
            pg_points = sorted(zip(x_pg, y_pg))
            x_pg, y_pg = zip(*pg_points) if pg_points else ([], [])
            
            if len(x_pg) >= 2:
                try:
                    pg_ip = PchipInterpolator(x_pg, y_pg)
                    xs_pg = np.logspace(np.log10(min(x_pg)), np.log10(max(x_pg)), 600)
                    ys_pg = pg_ip(xs_pg)
                    ax.plot(xs_pg, ys_pg, label=f"PostgreSQL {FOLDER_NAMES[folder_idx]}", 
                           color=COLORS[f"{folder}_pg"], linewidth=2, alpha=0.7)
                    ax.scatter(x_pg, y_pg, color=COLORS[f"{folder}_pg"], s=30, alpha=0.5)
                except:
                    ax.plot(x_pg, y_pg, label=f"PostgreSQL {FOLDER_NAMES[folder_idx]}", 
                           color=COLORS[f"{folder}_pg"], linewidth=2, alpha=0.7)
    
    # PostgreSQL СРЕДНЕЕ (яркая толстая линия)
    if query in average_means:
        x_avg_pg, y_avg_pg = [], []
        for ds in datasets_sorted:
            if ds in average_means and query in average_means[ds]:
                pg_val = average_means[ds][query].get("postgres")
                if pg_val is not None:
                    x_avg_pg.append(common_user_counts.get(ds, 0))
                    y_avg_pg.append(pg_val)
        
        if len(x_avg_pg) >= 2:
            avg_pg_points = sorted(zip(x_avg_pg, y_avg_pg))
            x_avg_pg, y_avg_pg = zip(*avg_pg_points) if avg_pg_points else ([], [])
            
            if len(x_avg_pg) >= 2:
                try:
                    pg_ip = PchipInterpolator(x_avg_pg, y_avg_pg)
                    xs_avg_pg = np.logspace(np.log10(min(x_avg_pg)), np.log10(max(x_avg_pg)), 600)
                    ys_avg_pg = pg_ip(xs_avg_pg)
                    ax.plot(xs_avg_pg, ys_avg_pg, label="PostgreSQL СРЕДНЕЕ", 
                           color=COLORS["avg_pg"], linewidth=4, alpha=1.0)
                    ax.scatter(x_avg_pg, y_avg_pg, color=COLORS["avg_pg"], 
                              s=50, edgecolors='black', zorder=10)
                except:
                    ax.plot(x_avg_pg, y_avg_pg, label="PostgreSQL СРЕДНЕЕ", 
                           color=COLORS["avg_pg"], linewidth=4, alpha=1.0)
    
    # Neo4j линии (пунктирные)
    for folder_idx, folder in enumerate(FOLDERS):
        if folder not in means_dict:
            continue
        
        x_neo, y_neo = [], []
        for ds in datasets_sorted:
            if (ds in means_dict[folder] and 
                query in means_dict[folder][ds] and 
                "neo4j" in means_dict[folder][ds][query]):
                val = means_dict[folder][ds][query]["neo4j"]
                if val is not None:
                    x_neo.append(common_user_counts.get(ds, 0))
                    y_neo.append(val)
        
        if len(x_neo) >= 2:
            neo_points = sorted(zip(x_neo, y_neo))
            x_neo, y_neo = zip(*neo_points) if neo_points else ([], [])
            
            if len(x_neo) >= 2:
                try:
                    neo_ip = PchipInterpolator(x_neo, y_neo)
                    xs_neo = np.logspace(np.log10(min(x_neo)), np.log10(max(x_neo)), 600)
                    ys_neo = neo_ip(xs_neo)
                    ax.plot(xs_neo, ys_neo, label=f"Neo4j {FOLDER_NAMES[folder_idx]}", 
                           color=COLORS[f"{folder}_neo"], linewidth=2, alpha=0.7, linestyle='--')
                    ax.scatter(x_neo, y_neo, color=COLORS[f"{folder}_neo"], s=30, alpha=0.5)
                except:
                    ax.plot(x_neo, y_neo, label=f"Neo4j {FOLDER_NAMES[folder_idx]}", 
                           color=COLORS[f"{folder}_neo"], linewidth=2, alpha=0.7, linestyle='--')
    
    # Neo4j СРЕДНЕЕ (яркая толстая пунктирная линия)
    if query in average_means:
        x_avg_neo, y_avg_neo = [], []
        for ds in datasets_sorted:
            if ds in average_means and query in average_means[ds]:
                neo_val = average_means[ds][query].get("neo4j")
                if neo_val is not None:
                    x_avg_neo.append(common_user_counts.get(ds, 0))
                    y_avg_neo.append(neo_val)
        
        if len(x_avg_neo) >= 2:
            avg_neo_points = sorted(zip(x_avg_neo, y_avg_neo))
            x_avg_neo, y_avg_neo = zip(*avg_neo_points) if avg_neo_points else ([], [])
            
            if len(x_avg_neo) >= 2:
                try:
                    neo_ip = PchipInterpolator(x_avg_neo, y_avg_neo)
                    xs_avg_neo = np.logspace(np.log10(min(x_avg_neo)), np.log10(max(x_avg_neo)), 600)
                    ys_avg_neo = neo_ip(xs_avg_neo)
                    ax.plot(xs_avg_neo, ys_avg_neo, label="Neo4j СРЕДНЕЕ", 
                           color=COLORS["avg_neo"], linewidth=4, alpha=1.0, linestyle='--')
                    ax.scatter(x_avg_neo, y_avg_neo, color=COLORS["avg_neo"], 
                              s=50, edgecolors='black', zorder=10)
                except:
                    ax.plot(x_avg_neo, y_avg_neo, label="Neo4j СРЕДНЕЕ", 
                           color=COLORS["avg_neo"], linewidth=4, alpha=1.0, linestyle='--')
    
    ax.set_xlabel("Количество пользователей")
    ax.set_ylabel("Среднее время выполнения (сек)")
    ax.set_title(f"Запрос: {query}")
    ax.grid(True, which="both", linestyle="--", alpha=0.4)
    ax.legend(loc='best', fontsize=9, ncol=2)

def plot_all_queries_charts(means_dict, average_means, common_user_counts, out_dir=CHARTS_DIR):
    """
    Рисует графики для всех запросов на одном графике каждый
    """
    out_dir.mkdir(exist_ok=True)
    
    queries = set()
    for folder in FOLDERS:
        if folder in means_dict:
            for ds, qs in means_dict[folder].items():
                queries.update(qs.keys())
    
    queries = sorted(queries)
    
    for q in queries:
        fig, ax = plt.subplots(figsize=(16, 10))
        
        plot_single_chart(means_dict, average_means, common_user_counts, q, ax)
        
        plt.tight_layout()
        path = out_dir / f"{q}_all_in_one.png"
        plt.savefig(path, dpi=160, bbox_inches='tight')
        plt.close()
        
        print(f"📊 Создан график: {path}")

def extract_metric_means(means_dict, metric="avg_time"):
    """Извлекает средние значения конкретной метрики из means_dict.

    means_dict содержит ключи вида 'qname' (для avg_time) и 'qname::metric'
    (для compute_avg, ttfr_avg).  Функция унифицирует доступ к любой метрике.

    Возвращает словарь той же формы, что и means_dict, но только для metric.
    Для avg_time использует обычные ключи запросов (без суффикса).
    Для остальных метрик ищет ключ 'qname::metric' и возвращает под ключом 'qname'.
    """
    result = {}
    for folder, folder_data in means_dict.items():
        folder_result = defaultdict(lambda: defaultdict(dict))
        for ds, queries in folder_data.items():
            for key, dbs in queries.items():
                if metric == "avg_time":
                    # Пропускаем составные ключи — они для других метрик
                    if "::" in key:
                        continue
                    qname = key
                else:
                    suffix = f"::{metric}"
                    if not key.endswith(suffix):
                        continue
                    qname = key[: -len(suffix)]
                for db in DBS:
                    val = dbs.get(db)
                    if val is not None:
                        folder_result[ds][qname][db] = val
        result[folder] = folder_result
    return result


def compute_average_means_for_metric(means_metric_dict):
    """Аналог compute_average_across_folders, но для уже отфильтрованного словаря."""
    all_datasets = set()
    all_queries = set()
    for folder in FOLDERS:
        if folder in means_metric_dict:
            all_datasets.update(means_metric_dict[folder].keys())
            for ds in means_metric_dict[folder]:
                all_queries.update(means_metric_dict[folder][ds].keys())

    average = defaultdict(lambda: defaultdict(dict))
    for ds in all_datasets:
        for query in all_queries:
            for db in DBS:
                values = []
                for folder in FOLDERS:
                    if (folder in means_metric_dict
                            and ds in means_metric_dict[folder]
                            and query in means_metric_dict[folder][ds]
                            and db in means_metric_dict[folder][ds][query]
                            and means_metric_dict[folder][ds][query][db] is not None):
                        values.append(means_metric_dict[folder][ds][query][db])
                if values:
                    average[ds][query][db] = sum(values) / len(values)
    return average


def plot_article_latency_breakdown(
    avg_means_total,
    avg_means_ttfr,
    common_user_counts,
    target_dataset="small",
    out_dir=CHARTS_DIR,
):
    """Статейный график: end-to-end latency как TTFR + хвост после первой строки.

    Это честнее прежнего compute-vs-transfer fallback: если TTFR есть, нижняя
    часть столбца показывает время до первой строки, верхняя — оставшееся время
    полного вычитывания результата. Если TTFR отсутствует, столбец рисуется как
    total latency без разбиения.
    """
    out_dir.mkdir(exist_ok=True)

    if target_dataset not in common_user_counts:
        available = sorted(common_user_counts.keys(), key=lambda d: common_user_counts.get(d, 0), reverse=True)
        target_dataset = available[0] if available else target_dataset

    queries = [q for q in FEATURED_ALL if q in avg_means_total.get(target_dataset, {})]
    if not queries:
        print("⚠️ article latency: нет данных для выбранного датасета")
        return

    x = np.arange(len(queries))
    width = 0.36

    fig, ax = plt.subplots(figsize=(max(12, len(queries) * 1.6), 7))
    colors = {
        "pg_ttfr": "#8B0000",
        "pg_tail": "#F1948A",
        "neo_ttfr": "#00008B",
        "neo_tail": "#85C1E9",
    }

    pg_ttfr_vals, pg_tail_vals, neo_ttfr_vals, neo_tail_vals = [], [], [], []
    for q in queries:
        pg_total = (avg_means_total.get(target_dataset, {}).get(q, {}).get("postgres") or 0.0) * 1000
        neo_total = (avg_means_total.get(target_dataset, {}).get(q, {}).get("neo4j") or 0.0) * 1000
        pg_ttfr = avg_means_ttfr.get(target_dataset, {}).get(q, {}).get("postgres")
        neo_ttfr = avg_means_ttfr.get(target_dataset, {}).get(q, {}).get("neo4j")

        pg_ttfr_ms = min(pg_total, (pg_ttfr * 1000) if pg_ttfr is not None else pg_total)
        neo_ttfr_ms = min(neo_total, (neo_ttfr * 1000) if neo_ttfr is not None else neo_total)

        pg_ttfr_vals.append(pg_ttfr_ms)
        pg_tail_vals.append(max(0.0, pg_total - pg_ttfr_ms))
        neo_ttfr_vals.append(neo_ttfr_ms)
        neo_tail_vals.append(max(0.0, neo_total - neo_ttfr_ms))

    ax.bar(x - width / 2, pg_ttfr_vals, width, color=colors["pg_ttfr"], label="PG TTFR", zorder=3)
    ax.bar(x - width / 2, pg_tail_vals, width, bottom=pg_ttfr_vals, color=colors["pg_tail"], label="PG после первой строки", zorder=3)
    ax.bar(x + width / 2, neo_ttfr_vals, width, color=colors["neo_ttfr"], label="Neo4j TTFR", zorder=3)
    ax.bar(x + width / 2, neo_tail_vals, width, bottom=neo_ttfr_vals, color=colors["neo_tail"], label="Neo4j после первой строки", zorder=3)

    totals_pg = np.array(pg_ttfr_vals) + np.array(pg_tail_vals)
    totals_neo = np.array(neo_ttfr_vals) + np.array(neo_tail_vals)
    for xi, pg_total, neo_total in zip(x, totals_pg, totals_neo):
        if pg_total > 0:
            ax.text(xi - width / 2, pg_total * 1.05, f"{pg_total:.0f}", ha="center", va="bottom", fontsize=8, rotation=90)
        if neo_total > 0:
            ax.text(xi + width / 2, neo_total * 1.05, f"{neo_total:.0f}", ha="center", va="bottom", fontsize=8, rotation=90)

    ax.set_yscale("log")
    ax.set_xticks(x)
    ax.set_xticklabels([FEATURED_LABELS.get(q, q) for q in queries], fontsize=9)
    ax.set_ylabel("Время, мс (log scale)")
    ax.set_title(
        f"End-to-end latency: TTFR и хвост после первой строки — {target_dataset} "
        f"({format_users(common_user_counts.get(target_dataset, 0))} users)",
        fontsize=12,
        fontweight="bold",
    )
    ax.grid(axis="y", linestyle="--", alpha=0.35, zorder=0)
    ax.legend(fontsize=9, ncol=2)
    ax.set_ylim(bottom=0.05)

    plt.tight_layout()
    path = out_dir / f"article_latency_breakdown_{target_dataset}.png"
    plt.savefig(path, dpi=170, bbox_inches="tight")
    plt.close()
    print(f"📊 Создан статейный latency-график: {path}")


def plot_speedup_chart(means_dict, average_means, common_user_counts, out_dir=CHARTS_DIR):
    """Для каждого запроса строит график соотношения pg/neo4j по мере роста датасета.

    ratio > 1 → PostgreSQL медленнее (Neo4j выигрывает).
    ratio < 1 → Neo4j медленнее (PostgreSQL выигрывает).
    ratio = 1 → паритет.
    """
    out_dir.mkdir(exist_ok=True)

    datasets_sorted = sorted(common_user_counts.keys(),
                             key=lambda d: common_user_counts.get(d, 0))

    # Собираем все запросы (без составных ключей metric)
    queries = set()
    for folder in FOLDERS:
        if folder in means_dict:
            for ds in means_dict[folder]:
                for key in means_dict[folder][ds]:
                    if "::" not in key:
                        queries.add(key)
    queries = sorted(queries)

    if not queries:
        print("⚠️ Нет данных для speedup chart")
        return

    # Одна фигура: все запросы на отдельных subplot'ах
    n = len(queries)
    ncols = min(4, n)
    nrows = (n + ncols - 1) // ncols
    fig, axes = plt.subplots(nrows, ncols, figsize=(6 * ncols, 4 * nrows))
    if n == 1:
        axes = [[axes]]
    elif nrows == 1:
        axes = [axes]

    for idx, q in enumerate(queries):
        row, col = divmod(idx, ncols)
        ax = axes[row][col] if nrows > 1 else axes[0][col]

        # Среднее по папкам
        x_avg, y_avg = [], []
        for ds in datasets_sorted:
            if ds in average_means and q in average_means[ds]:
                pg = average_means[ds][q].get("postgres")
                neo = average_means[ds][q].get("neo4j")
                if pg is not None and neo is not None and neo > 0:
                    x_avg.append(common_user_counts.get(ds, 0))
                    y_avg.append(pg / neo)

        if len(x_avg) >= 2:
            try:
                ip = PchipInterpolator(x_avg, y_avg)
                xs = np.logspace(np.log10(min(x_avg)), np.log10(max(x_avg)), 400)
                ax.plot(xs, ip(xs), color="#333333", linewidth=2.5, label="Среднее")
            except Exception:
                ax.plot(x_avg, y_avg, color="#333333", linewidth=2.5, label="Среднее")
        elif x_avg:
            ax.scatter(x_avg, y_avg, color="#333333", s=60, zorder=5)

        ax.axhline(1.0, color="gray", linewidth=1, linestyle="--", alpha=0.6)
        ax.fill_between(
            [common_user_counts.get(d, 0) for d in datasets_sorted],
            1.0, 1.0,   # placeholder — будет видно только при наличии данных
            alpha=0.0
        )

        ax.set_xscale("log")
        ax.set_title(q, fontsize=9)
        ax.set_xlabel("Пользователи", fontsize=7)
        ax.set_ylabel("PG / Neo4j", fontsize=7)
        ax.tick_params(labelsize=7)
        ax.grid(True, which="both", linestyle="--", alpha=0.3)

        # Закрашиваем области: > 1 — зелёный (Neo4j быстрее), < 1 — красный
        if x_avg:
            xs_fill = np.array(x_avg)
            ys_fill = np.array(y_avg)
            ax.fill_between(xs_fill, ys_fill, 1.0,
                            where=np.array(ys_fill) >= 1.0,
                            alpha=0.12, color="green", label="Neo4j быстрее")
            ax.fill_between(xs_fill, ys_fill, 1.0,
                            where=np.array(ys_fill) < 1.0,
                            alpha=0.12, color="red", label="PG быстрее")

    # Скрываем пустые subplot'ы
    for idx in range(n, nrows * ncols):
        row, col = divmod(idx, ncols)
        if nrows > 1:
            axes[row][col].set_visible(False)
        else:
            axes[0][col].set_visible(False)

    fig.suptitle("Speedup PG / Neo4j по запросам (> 1 → Neo4j быстрее)", fontsize=13, y=1.01)
    plt.tight_layout()
    path = out_dir / "speedup_all_queries.png"
    plt.savefig(path, dpi=150, bbox_inches="tight")
    plt.close()
    print(f"📊 Создан speedup-график: {path}")


def plot_compute_vs_transfer(
    means_compute,
    average_means_total,
    common_user_counts,
    target_dataset="very-small",
    out_dir=CHARTS_DIR,
):
    """Grouped stacked bar: для каждого запроса показывает compute vs transfer time.

    Для каждой БД (PG и Neo4j) рисует столбик:
      - нижняя часть  = compute_avg (серверное вычисление)
      - верхняя часть = avg_time - compute_avg (передача данных / I/O)

    Если compute_avg недоступен (старые файлы), использует avg_time * 0.9
    с предупреждением.
    """
    out_dir.mkdir(exist_ok=True)

    # Находим ближайший датасет к target_dataset
    if target_dataset not in common_user_counts:
        candidates = list(common_user_counts.keys())
        if not candidates:
            print("⚠️ compute_vs_transfer: нет данных")
            return
        target_dataset = candidates[0]
        print(f"⚠️ compute_vs_transfer: датасет '{target_dataset}' выбран как ближайший")

    # Собираем запросы
    queries = set()
    for ds, qs in average_means_total.items():
        for key in qs:
            if "::" not in key:
                queries.add(key)
    queries = sorted(queries)

    if not queries:
        print("⚠️ compute_vs_transfer: нет запросов")
        return

    # Строим данные
    pg_compute, pg_transfer, neo_compute, neo_transfer = [], [], [], []
    query_labels = []
    warned_fallback = False

    for q in queries:
        # Полное время (avg_time)
        pg_total = None
        neo_total = None
        if target_dataset in average_means_total and q in average_means_total[target_dataset]:
            pg_total = average_means_total[target_dataset][q].get("postgres")
            neo_total = average_means_total[target_dataset][q].get("neo4j")

        if pg_total is None and neo_total is None:
            continue

        # compute_avg
        pg_comp = None
        neo_comp = None
        if target_dataset in means_compute and q in means_compute[target_dataset]:
            pg_comp = means_compute[target_dataset][q].get("postgres")
            neo_comp = means_compute[target_dataset][q].get("neo4j")

        # Fallback: если нет compute_avg — используем 90% от avg_time
        if pg_comp is None and pg_total is not None:
            if not warned_fallback:
                print(f"⚠️ compute_vs_transfer: compute_avg отсутствует для некоторых запросов — "
                      f"используем avg_time * 0.9 как оценку.")
                warned_fallback = True
            pg_comp = pg_total * 0.9 if pg_total else 0.0

        if neo_comp is None and neo_total is not None:
            neo_comp = neo_total * 0.9 if neo_total else 0.0

        pg_total = pg_total or 0.0
        neo_total = neo_total or 0.0
        pg_comp = pg_comp or 0.0
        neo_comp = neo_comp or 0.0

        # Clip: compute не может быть больше total
        pg_comp = min(pg_comp, pg_total)
        neo_comp = min(neo_comp, neo_total)

        pg_compute.append(pg_comp * 1000)          # → мс
        pg_transfer.append((pg_total - pg_comp) * 1000)
        neo_compute.append(neo_comp * 1000)
        neo_transfer.append((neo_total - neo_comp) * 1000)
        query_labels.append(q)

    if not query_labels:
        print("⚠️ compute_vs_transfer: нет данных для выбранного датасета")
        return

    n = len(query_labels)
    x = np.arange(n)
    width = 0.35

    fig, ax = plt.subplots(figsize=(max(12, n * 0.9), 6))

    # PostgreSQL bars
    ax.bar(x - width / 2, pg_compute, width, label="PG compute", color="#FF4500", alpha=0.85)
    ax.bar(x - width / 2, pg_transfer, width, bottom=pg_compute,
           label="PG transfer", color="#FFB6C1", alpha=0.85)

    # Neo4j bars
    ax.bar(x + width / 2, neo_compute, width, label="Neo4j compute", color="#1E90FF", alpha=0.85)
    ax.bar(x + width / 2, neo_transfer, width, bottom=neo_compute,
           label="Neo4j transfer", color="#ADD8E6", alpha=0.85)

    ax.set_xticks(x)
    ax.set_xticklabels(query_labels, rotation=45, ha="right", fontsize=8)
    ax.set_ylabel("Время (мс)", fontsize=10)
    ax.set_title(
        f"Compute vs Transfer time — датасет: {target_dataset} "
        f"({format_users(common_user_counts.get(target_dataset, 0))} users)",
        fontsize=11
    )
    ax.legend(fontsize=9)
    ax.grid(axis="y", linestyle="--", alpha=0.4)
    plt.tight_layout()

    path = out_dir / f"compute_vs_transfer_{target_dataset}.png"
    plt.savefig(path, dpi=150, bbox_inches="tight")
    plt.close()
    print(f"📊 Создан compute-vs-transfer график: {path}")


def plot_compute_vs_total_featured(
    avg_means_total,
    avg_means_compute,
    common_user_counts,
    target_dataset="small",
    out_dir=CHARTS_DIR,
):
    """Grouped bar chart: для 6 показательных запросов сравнивает
    compute_avg (время вычисления на сервере) с avg_time (полное время).

    Левая группа — 3 запроса где Neo4j выигрывает.
    Правая группа — 3 запроса где PG выигрывает.
    Для каждого запроса 4 столбца: PG-compute, PG-total, N4J-compute, N4J-total.

    Если compute_avg недоступен (старые файлы) — помечает как оценку.
    """
    out_dir.mkdir(exist_ok=True)

    # Ищем ближайший доступный датасет
    if target_dataset not in common_user_counts:
        available = sorted(common_user_counts.keys(),
                           key=lambda d: common_user_counts.get(d, 0), reverse=True)
        target_dataset = available[0] if available else "small"

    has_compute = False   # флаг: есть ли реальные compute_avg данные

    def get_vals(q):
        """Возвращает (pg_comp, pg_total, neo_comp, neo_total) в мс."""
        nonlocal has_compute
        pg_tot  = (avg_means_total.get(target_dataset, {}).get(q, {}).get("postgres") or 0) * 1000
        neo_tot = (avg_means_total.get(target_dataset, {}).get(q, {}).get("neo4j")    or 0) * 1000
        pg_cmp  = (avg_means_compute.get(target_dataset, {}).get(q, {}).get("postgres") or None)
        neo_cmp = (avg_means_compute.get(target_dataset, {}).get(q, {}).get("neo4j")    or None)

        if pg_cmp is not None:
            pg_cmp  *= 1000
            has_compute = True
        else:
            pg_cmp = pg_tot * 0.9   # оценка

        if neo_cmp is not None:
            neo_cmp *= 1000
            has_compute = True
        else:
            neo_cmp = neo_tot * 0.9

        # compute не может превышать total
        pg_cmp  = min(pg_cmp,  pg_tot)
        neo_cmp = min(neo_cmp, neo_tot)
        return pg_cmp, pg_tot, neo_cmp, neo_tot

    # Собираем данные по двум группам
    neo_data = [get_vals(q) for q in FEATURED_NEO4J]
    pg_data  = [get_vals(q) for q in FEATURED_PG]

    # ── Рисуем ───────────────────────────────────────────────────────────────
    fig, axes = plt.subplots(1, 2, figsize=(18, 7),
                             gridspec_kw={"width_ratios": [1, 1]})
    fig.suptitle(
        f"Время вычисления vs полное время — {target_dataset} "
        f"({format_users(common_user_counts.get(target_dataset, 0))} пользователей)"
        + ("" if has_compute else "\n(compute — оценка 90% от avg_time; запустите бенчмарк повторно для точных данных)"),
        fontsize=13, y=1.02
    )

    W = 0.18   # ширина одного столбца
    OFFSETS = [-1.5*W, -0.5*W, 0.5*W, 1.5*W]  # PG-comp, PG-tot, N4J-comp, N4J-tot

    COLORS_4 = {
        "pg_comp":  "#C0392B",   # тёмно-красный
        "pg_tot":   "#F1948A",   # светло-красный
        "neo_comp": "#1A5276",   # тёмно-синий
        "neo_tot":  "#85C1E9",   # светло-синий
    }

    panel_data = [
        (axes[0], neo_data, FEATURED_NEO4J, "Neo4j быстрее", "#d5f5e3"),
        (axes[1], pg_data,  FEATURED_PG,    "PostgreSQL быстрее", "#fdebd0"),
    ]

    for ax, data, queries, title, bg in panel_data:
        ax.set_facecolor(bg)
        xs = np.arange(len(queries))

        bars_pg_comp  = [d[0] for d in data]
        bars_pg_tot   = [d[1] for d in data]
        bars_neo_comp = [d[2] for d in data]
        bars_neo_tot  = [d[3] for d in data]

        ax.bar(xs + OFFSETS[0], bars_pg_comp,  W, color=COLORS_4["pg_comp"],
               label="PG — вычисление",  zorder=3)
        ax.bar(xs + OFFSETS[1], bars_pg_tot,   W, color=COLORS_4["pg_tot"],
               label="PG — полное время", zorder=3)
        ax.bar(xs + OFFSETS[2], bars_neo_comp, W, color=COLORS_4["neo_comp"],
               label="Neo4j — вычисление", zorder=3)
        ax.bar(xs + OFFSETS[3], bars_neo_tot,  W, color=COLORS_4["neo_tot"],
               label="Neo4j — полное время", zorder=3)

        # Значения над столбцами
        for xi, (pc, pt, nc, nt) in enumerate(data):
            for offset, val, clr in [
                (OFFSETS[0], pc, COLORS_4["pg_comp"]),
                (OFFSETS[1], pt, COLORS_4["pg_comp"]),
                (OFFSETS[2], nc, COLORS_4["neo_comp"]),
                (OFFSETS[3], nt, COLORS_4["neo_comp"]),
            ]:
                if val > 0:
                    label_ms = f"{val:.0f}" if val >= 1 else f"{val:.2f}"
                    ax.text(xi + offset, val * 1.03, label_ms,
                            ha="center", va="bottom", fontsize=6.5,
                            color="black", rotation=90 if val > 50 else 0)

        ax.set_yscale("log")
        ax.set_xticks(xs)
        ax.set_xticklabels(
            [FEATURED_LABELS.get(q, q) for q in queries],
            fontsize=9, ha="center"
        )
        ax.set_ylabel("Время (мс, log scale)", fontsize=10)
        ax.set_title(title, fontsize=11, fontweight="bold")
        ax.legend(fontsize=8, loc="upper right")
        ax.grid(axis="y", linestyle="--", alpha=0.4, zorder=0)
        ax.set_ylim(bottom=0.1)

    plt.tight_layout()
    path = out_dir / f"featured_compute_vs_total_{target_dataset}.png"
    plt.savefig(path, dpi=160, bbox_inches="tight")
    plt.close()
    if not has_compute:
        print(f"⚠️  featured chart: compute_avg не найден — используется оценка. "
              f"Запустите бенчмарк с новым кодом для точных данных.")
    print(f"📊 Создан featured compute-vs-total график: {path}")


def _pick_summary_dataset(average_means, common_user_counts, preferred=None):
    """Выбирает датасет для правой панели финального графика."""
    preferred = preferred or ["small", "medium", "very-small", "tiny", "super-tiny"]
    available = []
    for ds in common_user_counts:
        present = [
            q for q in FEATURED_ALL
            if average_means.get(ds, {}).get(q, {}).get("postgres") is not None
            and average_means.get(ds, {}).get(q, {}).get("neo4j") is not None
        ]
        if present:
            available.append((ds, len(present), common_user_counts.get(ds, 0)))

    for ds in preferred:
        if any(item[0] == ds for item in available):
            return ds

    if not available:
        return None
    available.sort(key=lambda item: (item[1], item[2]), reverse=True)
    return available[0][0]


def plot_final_article_summary(
    average_means,
    common_user_counts,
    target_dataset=None,
    out_dir=CHARTS_DIR,
):
    """Один финальный график вместо набора разрозненных PNG.

    Левая панель показывает главный вывод по масштабу: PG / Neo4j.
    Правая панель показывает абсолютные задержки для репрезентативного размера.
    """
    out_dir.mkdir(exist_ok=True)
    target_dataset = target_dataset or _pick_summary_dataset(average_means, common_user_counts)
    if target_dataset is None:
        print("⚠️ final summary: нет данных для графика")
        return None

    datasets_sorted = sorted(common_user_counts.keys(), key=lambda d: common_user_counts.get(d, 0))
    query_colors = {
        "shortest_path_length": "#1f77b4",
        "bfs_5hop": "#2ca02c",
        "mutual_reachable_3hop": "#17becf",
        "friends_of_friends": "#d62728",
        "friend_recommendations": "#ff7f0e",
        "cohort_analysis": "#9467bd",
    }

    fig, (ax_speed, ax_latency) = plt.subplots(
        1,
        2,
        figsize=(18, 7),
        gridspec_kw={"width_ratios": [1.35, 1]},
    )

    all_ratios = []
    for q in FEATURED_ALL:
        xs, ratios = [], []
        for ds in datasets_sorted:
            pg = average_means.get(ds, {}).get(q, {}).get("postgres")
            neo = average_means.get(ds, {}).get(q, {}).get("neo4j")
            if pg is None or neo is None or neo <= 0:
                continue
            xs.append(common_user_counts.get(ds, 0))
            ratios.append(pg / neo)

        if not xs:
            continue

        all_ratios.extend(ratios)
        label = FEATURED_LABELS.get(q, q).replace("\n", " ")
        ax_speed.plot(
            xs,
            ratios,
            marker="o",
            linewidth=2.2,
            markersize=5,
            color=query_colors.get(q, "#333333"),
            label=label,
        )

    if all_ratios:
        ymin = max(0.03, min(all_ratios) / 1.8)
        ymax = max(2.0, max(all_ratios) * 1.8)
    else:
        ymin, ymax = 0.1, 10.0

    ax_speed.axhline(1.0, color="#444444", linestyle="--", linewidth=1.2)
    ax_speed.axhspan(1.0, ymax, color="#2ca02c", alpha=0.07)
    ax_speed.axhspan(ymin, 1.0, color="#d62728", alpha=0.07)
    ax_speed.text(0.02, 0.94, "выше 1: Neo4j быстрее", transform=ax_speed.transAxes, fontsize=9, color="#1b5e20")
    ax_speed.text(0.02, 0.04, "ниже 1: PostgreSQL быстрее", transform=ax_speed.transAxes, fontsize=9, color="#7f1d1d")
    ax_speed.set_xscale("log")
    ax_speed.set_yscale("log")
    ax_speed.set_ylim(ymin, ymax)
    ax_speed.set_xlabel("Пользователи")
    ax_speed.set_ylabel("Speedup: PostgreSQL time / Neo4j time")
    ax_speed.set_title("Кто быстрее при росте графа", fontweight="bold")
    ax_speed.grid(True, which="both", linestyle="--", alpha=0.3)
    ax_speed.legend(fontsize=8, loc="best")

    queries = [
        q for q in FEATURED_ALL
        if average_means.get(target_dataset, {}).get(q, {}).get("postgres") is not None
        and average_means.get(target_dataset, {}).get(q, {}).get("neo4j") is not None
    ]
    x = np.arange(len(queries))
    width = 0.36
    pg_vals = [
        average_means[target_dataset][q]["postgres"] * 1000
        for q in queries
    ]
    neo_vals = [
        average_means[target_dataset][q]["neo4j"] * 1000
        for q in queries
    ]

    ax_latency.bar(x - width / 2, pg_vals, width, label="PostgreSQL", color="#C0392B", zorder=3)
    ax_latency.bar(x + width / 2, neo_vals, width, label="Neo4j", color="#1F618D", zorder=3)

    for xi, pg_ms, neo_ms in zip(x, pg_vals, neo_vals):
        if pg_ms <= 0 or neo_ms <= 0:
            continue
        if pg_ms > neo_ms:
            txt = f"Neo4j x{pg_ms / neo_ms:.1f}"
            ypos = max(pg_ms, neo_ms) * 1.15
            color = "#1b5e20"
        else:
            txt = f"PG x{neo_ms / pg_ms:.1f}"
            ypos = max(pg_ms, neo_ms) * 1.15
            color = "#7f1d1d"
        ax_latency.text(xi, ypos, txt, ha="center", va="bottom", fontsize=8, color=color, rotation=0)

    ax_latency.set_yscale("log")
    ax_latency.set_xticks(x)
    ax_latency.set_xticklabels([FEATURED_LABELS.get(q, q) for q in queries], fontsize=8)
    ax_latency.set_ylabel("Среднее время, мс (log scale)")
    ax_latency.set_title(
        f"Абсолютная latency: {target_dataset} "
        f"({format_users(common_user_counts.get(target_dataset, 0))} users)",
        fontweight="bold",
    )
    ax_latency.grid(axis="y", which="both", linestyle="--", alpha=0.3, zorder=0)
    ax_latency.legend(fontsize=9)

    fig.suptitle(
        "PostgreSQL vs Neo4j: итоговые графики по 6 ключевым запросам",
        fontsize=15,
        fontweight="bold",
        y=1.02,
    )
    plt.tight_layout()
    path = out_dir / "final_benchmark_summary.png"
    plt.savefig(path, dpi=180, bbox_inches="tight")
    plt.close()
    print(f"📊 Создан итоговый график: {path}")
    return path


def plot_featured_speedup_clean(
    average_means,
    common_user_counts,
    out_dir=CHARTS_DIR,
):
    """Отдельный чистый speedup-график: только оси, шкалы и легенда."""
    out_dir.mkdir(exist_ok=True)
    datasets_sorted = sorted(common_user_counts.keys(), key=lambda d: common_user_counts.get(d, 0))
    query_colors = {
        "shortest_path_length": "#1f77b4",
        "bfs_5hop": "#2ca02c",
        "mutual_reachable_3hop": "#17becf",
        "friends_of_friends": "#d62728",
        "friend_recommendations": "#ff7f0e",
        "cohort_analysis": "#9467bd",
    }

    fig, ax = plt.subplots(figsize=(10, 6))
    all_ratios = []
    for q in FEATURED_ALL:
        xs, ratios = [], []
        for ds in datasets_sorted:
            pg = average_means.get(ds, {}).get(q, {}).get("postgres")
            neo = average_means.get(ds, {}).get(q, {}).get("neo4j")
            if pg is None or neo is None or neo <= 0:
                continue
            xs.append(common_user_counts.get(ds, 0))
            ratios.append(pg / neo)

        if not xs:
            continue

        all_ratios.extend(ratios)
        ax.plot(
            xs,
            ratios,
            marker="o",
            linewidth=2.2,
            markersize=5,
            color=query_colors.get(q, "#333333"),
            label=FEATURED_LABELS.get(q, q).replace("\n", " "),
        )

    if all_ratios:
        ymin = max(0.03, min(all_ratios) / 1.8)
        ymax = max(2.0, max(all_ratios) * 1.8)
    else:
        ymin, ymax = 0.1, 10.0

    ax.axhline(1.0, color="#444444", linestyle="--", linewidth=1.1, alpha=0.8)
    ax.axhspan(1.0, ymax, color="#2ca02c", alpha=0.08, zorder=0)
    ax.axhspan(ymin, 1.0, color="#d62728", alpha=0.08, zorder=0)
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.set_ylim(ymin, ymax)
    ax.set_xlabel("Пользователи")
    ax.set_ylabel("PostgreSQL time / Neo4j time")
    ax.grid(True, which="both", linestyle="--", alpha=0.3)
    ax.legend(fontsize=8, loc="best")

    plt.tight_layout()
    path = out_dir / "speedup_featured_clean.png"
    plt.savefig(path, dpi=180, bbox_inches="tight")
    plt.close()
    print(f"📊 Создан чистый speedup-график: {path}")
    return path


def plot_write_throughput_summary(throughput_data, source_path=None, out_dir=CHARTS_DIR):
    """Финальный график write-throughput: ops/sec по фазам и конфигам."""
    if not throughput_data:
        print("⚠️ write-throughput chart: нет реальных результатов")
        return None

    results = throughput_data.get("results", {})
    configs = [
        cfg for cfg in FOLDERS
        if results.get(cfg, {}).get("status") == "success"
        and results.get(cfg, {}).get("postgres")
        and results.get(cfg, {}).get("neo4j")
    ]
    if not configs:
        print("⚠️ write-throughput chart: нет успешных измерений")
        return None

    phases = [
        ("users", "Пользователи"),
        ("relationships", "Связи"),
        ("total", "Итого"),
    ]
    fig, axes = plt.subplots(1, len(phases), figsize=(17, 5.8), sharey=True)
    if len(phases) == 1:
        axes = [axes]

    x = np.arange(len(configs))
    width = 0.36
    max_value = 0.0

    for ax, (phase_key, phase_label) in zip(axes, phases):
        pg_vals = [
            results[cfg]["postgres"][phase_key]["ops_per_second"]
            for cfg in configs
        ]
        neo_vals = [
            results[cfg]["neo4j"][phase_key]["ops_per_second"]
            for cfg in configs
        ]
        max_value = max(max_value, *(pg_vals or [0]), *(neo_vals or [0]))

        ax.bar(x - width / 2, pg_vals, width, color="#C0392B", label="PostgreSQL", zorder=3)
        ax.bar(x + width / 2, neo_vals, width, color="#1F618D", label="Neo4j", zorder=3)

        for xi, pg_ops, neo_ops in zip(x, pg_vals, neo_vals):
            for offset, value in [(-width / 2, pg_ops), (width / 2, neo_ops)]:
                if value > 0:
                    ax.text(
                        xi + offset,
                        value * 1.04,
                        f"{value:,.0f}".replace(",", " "),
                        ha="center",
                        va="bottom",
                        fontsize=8,
                        rotation=90,
                    )

            if pg_ops > 0 and neo_ops > 0:
                if pg_ops >= neo_ops:
                    label = f"PG x{pg_ops / neo_ops:.1f}"
                    color = "#7f1d1d"
                else:
                    label = f"Neo4j x{neo_ops / pg_ops:.1f}"
                    color = "#1b5e20"
                ax.text(
                    xi,
                    max(pg_ops, neo_ops) * 1.35,
                    label,
                    ha="center",
                    va="bottom",
                    fontsize=8,
                    color=color,
                )

        ax.set_title(phase_label, fontweight="bold")
        ax.set_xticks(x)
        ax.set_xticklabels([cfg.upper() for cfg in configs])
        ax.grid(axis="y", linestyle="--", alpha=0.3, zorder=0)
        ax.set_yscale("log")

    metadata = throughput_data.get("metadata", {})
    users = metadata.get("users")
    relationships = metadata.get("relationships")
    batch_size = metadata.get("batch_size")
    subtitle = (
        f"{format_users(users)} users, {format_users(relationships)} relationships, "
        f"batch={batch_size}"
        if users is not None and relationships is not None and batch_size is not None
        else "write workload"
    )
    axes[0].set_ylabel("Операций записи в секунду (log scale)")
    axes[-1].legend(fontsize=9, loc="upper left")
    upper = max_value * 2.2 if max_value > 0 else 10
    for ax in axes:
        ax.set_ylim(bottom=1, top=upper)

    source_note = f"\nsource: {source_path}" if source_path else ""
    fig.suptitle(
        f"Write throughput PostgreSQL vs Neo4j\n{subtitle}{source_note}",
        fontsize=14,
        fontweight="bold",
        y=1.06,
    )
    plt.tight_layout()
    path = out_dir / "write_throughput_summary.png"
    plt.savefig(path, dpi=180, bbox_inches="tight")
    plt.close()
    print(f"📊 Создан throughput-график: {path}")
    return path


def write_write_throughput_report(throughput_data, source_path=None, out_dir=WRITE_THROUGHPUT_DIR):
    """Пишет компактную текстовую сводку вместо графика throughput."""
    if not throughput_data:
        print("⚠️ write-throughput report: нет реальных результатов")
        return None

    rows = [
        row for row in iter_write_throughput_rows(throughput_data)
        if row["result"].get("status") == "success"
        and row["result"].get("postgres")
        and row["result"].get("neo4j")
    ]
    if not rows:
        print("⚠️ write-throughput report: нет успешных измерений")
        return None

    metadata = throughput_data.get("metadata", {})
    lines = [
        "# Write Throughput Summary",
        "",
        f"- Source: `{source_path}`" if source_path else "- Source: latest write-throughput result",
        f"- Size profile: `{metadata.get('size_profile') or 'single'}`",
        f"- Batch size: `{metadata.get('batch_size', 'n/a')}`",
        f"- Operation: {metadata.get('operation_definition', 'one write operation')}",
        "",
        "| Workload | Config | Users | Relationships | PG total ops/s | Neo4j total ops/s | Winner |",
        "|---|---|---:|---:|---:|---:|---:|",
    ]

    total_speedups = []
    pg_wins = 0
    neo_wins = 0
    for row in rows:
        cfg = row["config"]
        result = row["result"]
        pg = result["postgres"]
        neo = result["neo4j"]
        pg_total = pg["total"]["ops_per_second"]
        neo_total = neo["total"]["ops_per_second"]
        speedup = (pg_total / neo_total) if neo_total else 0.0
        if speedup >= 1:
            total_speedups.append(speedup)
            pg_wins += 1
            winner = f"PostgreSQL x{speedup:.1f}"
        else:
            neo_speedup = (neo_total / pg_total) if pg_total else 0.0
            total_speedups.append(neo_speedup)
            neo_wins += 1
            winner = f"Neo4j x{neo_speedup:.1f}"

        lines.append(
            f"| {row['workload_name']} | {cfg} | "
            f"{row['users'] or 'n/a'} | {row['relationships'] or 'n/a'} | "
            f"{pg_total:,.0f} | {neo_total:,.0f} | {winner} |"
        )

    avg_speedup = sum(total_speedups) / len(total_speedups) if total_speedups else 0.0
    if pg_wins and not neo_wins:
        conclusion = "PostgreSQL is faster for write throughput in all measured workload/config combinations."
    elif neo_wins and not pg_wins:
        conclusion = "Neo4j is faster for write throughput in all measured workload/config combinations."
    else:
        conclusion = f"Wins are split: PostgreSQL {pg_wins}, Neo4j {neo_wins}."
    lines.extend([
        "",
        f"**Conclusion:** {conclusion} Average winner advantage: **x{avg_speedup:.1f}**.",
        "",
        "This result is about batched insert throughput only. It does not change the read-query conclusions.",
        "",
    ])

    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / "write_throughput_summary.md"
    path.write_text("\n".join(lines), encoding="utf-8")
    print(f"📝 Write-throughput сводка сохранена: {path}")
    print(f"   {conclusion} Среднее преимущество победителя x{avg_speedup:.1f}")
    return path


def write_bulk_load_report(load_entries, out_dir=LOAD_METRICS_DIR):
    """Пишет сводку по фактической загрузке/дозагрузке основного забега."""
    if not load_entries:
        print("⚠️ bulk-load report: нет сохраненных load_metrics")
        return None

    lines = [
        "# Bulk Load Throughput Summary",
        "",
        "These numbers come from the actual dataset load/incremental-load phase of the main benchmark run.",
        "They measure the benchmark import pipeline, not a standalone OLTP write microbenchmark.",
        "",
        "| Dataset | Mode | User ops | Rel ops | PG total ops/s | Neo4j total ops/s | Winner | Parallel load time |",
        "|---|---|---:|---:|---:|---:|---:|---:|",
    ]

    pg_wins = 0
    neo_wins = 0
    speedups = []

    for size, path, js in load_entries:
        pg_metrics = js["postgres"]["metrics"]
        neo_metrics = js["neo4j"]["metrics"]
        users = int(pg_metrics.get("users_operations") or neo_metrics.get("users_operations") or 0)
        rels = int(pg_metrics.get("relationships_operations") or neo_metrics.get("relationships_operations") or 0)

        pg_seconds = float(pg_metrics.get("users_seconds", 0)) + float(pg_metrics.get("relationships_seconds", 0))
        neo_seconds = float(neo_metrics.get("users_seconds", 0)) + float(neo_metrics.get("relationships_seconds", 0))
        ops = users + rels
        pg_ops = ops / pg_seconds if pg_seconds > 0 else 0.0
        neo_ops = ops / neo_seconds if neo_seconds > 0 else 0.0

        if pg_ops >= neo_ops and neo_ops > 0:
            winner = f"PostgreSQL x{pg_ops / neo_ops:.1f}"
            pg_wins += 1
            speedups.append(pg_ops / neo_ops)
        elif pg_ops > 0:
            winner = f"Neo4j x{neo_ops / pg_ops:.1f}"
            neo_wins += 1
            speedups.append(neo_ops / pg_ops)
        else:
            winner = "n/a"

        mode = "incremental" if js.get("incremental") else "full"
        lines.append(
            f"| {size} | {mode} | {users:,} | {rels:,} | "
            f"{pg_ops:,.0f} | {neo_ops:,.0f} | {winner} | "
            f"{float(js.get('total_parallel_seconds', 0)):.2f}s |"
        )

    if pg_wins > neo_wins:
        conclusion = f"PostgreSQL wins more load stages ({pg_wins}/{len(load_entries)})."
    elif neo_wins > pg_wins:
        conclusion = f"Neo4j wins more load stages ({neo_wins}/{len(load_entries)})."
    else:
        conclusion = f"Load-stage wins are split ({pg_wins}/{len(load_entries)} PostgreSQL, {neo_wins}/{len(load_entries)} Neo4j)."

    avg_speedup = sum(speedups) / len(speedups) if speedups else 0.0
    lines.extend([
        "",
        f"**Conclusion:** {conclusion} Average winner advantage across load stages: **x{avg_speedup:.1f}**.",
        "",
        "Caveat: the main benchmark loads data once per dataset size, not once per Docker config. "
        "Use `make test-write-throughput` only when a three-config standalone write test is required.",
        "",
    ])

    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / "bulk_load_throughput_summary.md"
    path.write_text("\n".join(lines), encoding="utf-8")
    print(f"📝 Bulk-load сводка сохранена: {path}")
    return path


def write_recovered_bulk_load_report(log_path, recovered_entries, out_dir=LOAD_METRICS_DIR):
    """Пишет bulk-load сводку, восстановленную из старого лога менеджера."""
    if not recovered_entries:
        print("⚠️ recovered bulk-load report: не удалось восстановить загрузку из старых логов")
        return None

    lines = [
        "# Bulk Load Throughput Summary",
        "",
        f"- Source log: `{log_path}`",
        "- Recovery mode: dataset_manager timestamps only",
        "",
        "These numbers are reconstructed from the old run without re-running the benchmark. "
        "They measure total wall-clock time of the parallel load stage.",
        "",
        "**Limitation:** old logs do not contain structured per-database loader timings. "
        "This table therefore cannot say whether PostgreSQL or Neo4j loaded faster for that old run.",
        "",
        "| Dataset | Mode | User ops | Relationship ops | Parallel load time | Total ops/s |",
        "|---|---|---:|---:|---:|---:|",
    ]

    total_ops = 0
    total_seconds = 0.0
    for entry in recovered_entries:
        ops = entry["users"] + entry["relationships"]
        total_ops += ops
        total_seconds += entry["seconds"]
        lines.append(
            f"| {entry['size']} | {entry['mode']} | "
            f"{entry['users']:,} | {entry['relationships']:,} | "
            f"{entry['seconds']:.2f}s | {entry['ops_per_second']:,.0f} |"
        )

    avg_ops = total_ops / total_seconds if total_seconds > 0 else 0.0
    lines.extend([
        "",
        f"**Overall recovered load throughput:** {avg_ops:,.0f} operations/sec "
        f"across {total_ops:,} inserted users/relationships.",
        "",
        "Future runs save structured `results/varied/load_metrics/load_<size>.json`, "
        "so the same report can include PostgreSQL vs Neo4j loader timings without recovery.",
        "",
    ])

    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / "bulk_load_throughput_summary.md"
    path.write_text("\n".join(lines), encoding="utf-8")
    print(f"📝 Bulk-load сводка восстановлена без прогона: {path}")
    return path


def plot_manuscript_figures(out_dir):
    data, _ = load_all_benchmarks()
    users = tuple(sorted(DEFAULT_USER_COUNT.values()))
    rows_by_profile = {}
    for profile in FOLDERS:
        rows = data.get(profile, [])
        results = {row["metadata"]["dataset_size"]["users_count"]: row for _, row in rows}
        if len(rows) != len(users) or tuple(sorted(results)) != users:
            raise ValueError(f"Expected seven historical dataset sizes for {profile}")
        rows_by_profile[profile] = results

    out_dir.mkdir(parents=True, exist_ok=True)
    for number, query in enumerate(FEATURED_ALL, start=1):
        fig, ax = plt.subplots(figsize=(6.8, 3.2), layout="constrained")
        for engine, label, suffix, linestyle in (
            ("postgres", "PostgreSQL", "pg", "-"), ("neo4j", "Neo4j", "neo", "--")
        ):
            for profile, marker in zip(FOLDERS, ("o", "s", "^")):
                times = [rows_by_profile[profile][size][engine][query]["avg_time"] for size in users]
                ax.plot(users, [np.nan if time is None else time for time in times],
                        label=f"{label}, {profile}", color=COLORS[f"{profile}_{suffix}"],
                        linestyle=linestyle, marker=marker, markersize=3.6, linewidth=1.35)
        ax.set(xlabel="Number of users", ylabel="Mean execution time (s)", xlim=(0, 525_000))
        ax.set_xticks(users, [f"{size // 1_000}k" for size in users])
        plt.setp(ax.get_xticklabels(), rotation=60, ha="right", fontsize=8)
        ax.xaxis.get_major_ticks()[0].set_pad(22)
        ax.grid(axis="y", color="#E2E7ED", linewidth=0.7)
        ax.set_axisbelow(True)
        handles, labels = ax.get_legend_handles_labels()
        order = (0, 3, 1, 4, 2, 5)
        ax.legend([handles[i] for i in order], [labels[i] for i in order],
                  loc="lower center", bbox_to_anchor=(0.5, 1.01), ncol=3, fontsize=8, frameon=False)
        for extension in ("png", "svg"):
            fig.savefig(out_dir / f"fig_{number}_{query}.{extension}", dpi=300)
        plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description="Построение графиков бенчмарка")
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--remeasure-dir", type=Path, help="Папка JSON с парным перемером mutual_reachable_3hop")
    modes.add_argument("--manuscript-dir", type=Path, help="Папка для шести исторических рисунков рукописи")
    args = parser.parse_args()
    if args.remeasure_dir is not None:
        from plot_paired_remeasure import plot_paired_remeasure

        plot_paired_remeasure(args.remeasure_dir, FOLDERS, COLORS)
        return
    if args.manuscript_dir is not None:
        plot_manuscript_figures(args.manuscript_dir)
        return

    print("📂 Загружаю benchmark-файлы из трех папок: poor, medium, rich")
    
    all_data, all_user_counts = load_all_benchmarks()
    
    if not all_data:
        print("❌ Не найдены данные ни в одной из папок.")
        return
    
    print(f"✅ Успешно загружены данные из {len(all_data)} папок")
    
    agg_dict = aggregate_by_dataset_folder(all_data)
    # Полный means_dict (все метрики, включая ::compute_avg, ::ttfr_avg)
    means_dict_all = compute_means_by_folder(agg_dict, include_extra_metrics=True)
    # Только avg_time — для совместимости со старыми chart-функциями
    means_dict = compute_means_by_folder(agg_dict, include_extra_metrics=False)
    common_user_counts = get_common_user_counts(all_user_counts)
    # average_means содержит только avg_time (include_extra_metrics=False по умолчанию)
    average_means = compute_average_across_folders(means_dict, all_user_counts)

    # Анализ и вывод в консоль (только avg_time)
    analysis = analyze_and_summarize(average_means, common_user_counts)

    # Финальный режим: один компактный график вместо набора дублирующих PNG.
    plot_final_article_summary(average_means, common_user_counts)
    plot_featured_speedup_clean(average_means, common_user_counts)

    throughput_path, throughput_data = load_latest_write_throughput()
    if throughput_data:
        write_write_throughput_report(throughput_data, source_path=throughput_path)
    else:
        print(
            "⚠️ write-throughput результатов пока нет. "
            "Запустите `make test-write-throughput`, затем повторите `make charts`."
        )

    print("\n✅ ВСЁ ГОТОВО!")
    print(f"✅ Анализ выполнен для {len(analysis)} запросов")
    print(f"✅ Графики сохранены в папке: {CHARTS_DIR}")

if __name__ == "__main__":
    main()
