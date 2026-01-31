#!/usr/bin/env python3
import json
from pathlib import Path
from collections import defaultdict
import numpy as np
import matplotlib.pyplot as plt
from scipy.interpolate import PchipInterpolator

# Папки с данными
FOLDERS = ["poor", "medium", "rich"]
FOLDER_NAMES = ["2GB RAM, 1 CPU", "4GB RAM, 1.5 CPU", "6GB RAM, 2.5 CPU"]
CHARTS_DIR = Path("charts")
CHARTS_DIR.mkdir(exist_ok=True)

DEFAULT_USER_COUNT = {
    "super-tiny": 5_000,
    "tiny": 10_000, 
    "very-small": 20_000,
    "small": 50_000,
    "medium": 100_000,
    "large": 250_000,
    "x-large": 500_000,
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
                    elif isinstance(qobj, list):
                        vals = [float(x) for x in qobj if x is not None]
                        folder_agg[dataset][qname][db].extend(vals)
        
        agg[folder] = folder_agg
    
    return agg

def compute_means_by_folder(agg_dict):
    means = {}
    
    for folder, agg in agg_dict.items():
        folder_means = defaultdict(lambda: defaultdict(dict))
        
        for ds, queries in agg.items():
            for qname, dbs in queries.items():
                for db in DBS:
                    vals = dbs.get(db, [])
                    folder_means[ds][qname][db] = (sum(vals) / len(vals)) if vals else None
        
        means[folder] = folder_means
    
    return means

def compute_average_across_folders(means_dict, user_counts_dict):
    all_datasets = set()
    for folder in FOLDERS:
        if folder in means_dict:
            all_datasets.update(means_dict[folder].keys())
    
    all_queries = set()
    for folder in FOLDERS:
        if folder in means_dict:
            for ds in means_dict[folder]:
                all_queries.update(means_dict[folder][ds].keys())
    
    average_means = defaultdict(lambda: defaultdict(dict))
    
    for ds in all_datasets:
        for query in all_queries:
            for db in DBS:
                values = []
                
                for folder in FOLDERS:
                    if (folder in means_dict and 
                        ds in means_dict[folder] and 
                        query in means_dict[folder][ds] and
                        db in means_dict[folder][ds][query] and
                        means_dict[folder][ds][query][db] is not None):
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
    
    crossings = sorted(set(crossings))
    out["crossings"] = crossings
    out["initial"] = "pg" if diff[0] < 0 else ("neo" if diff[0] > 0 else "equal")
    out["final"] = "pg" if diff[-1] < 0 else ("neo" if diff[-1] > 0 else "equal")
    
    rels = np.abs(pg_dense - neo_dense) / np.maximum(pg_dense, neo_dense) * 100.0
    if np.any(np.isfinite(rels)):
        mi = int(np.nanargmax(rels))
        out["max_rel_pct"] = float(rels[mi])
        out["winner_at_max"] = "pg" if pg_dense[mi] < neo_dense[mi] else "neo"
        out["x_at_max"] = float(xs_dense[mi])
    
    return out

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
    
    criticals = []
    for q, v in analysis.items():
        c = v.get("critical")
        if c:
            criticals.append(c)
    
    global_threshold = int(np.median(criticals)) if criticals else None
    
    print("\n" + "="*80)
    print("           АНАЛИЗ РЕЗУЛЬТАТОВ (СРЕДНЕЕ ПО ВСЕМ КОНФИГУРАЦИЯМ)")
    print("="*80 + "\n")
    
    for l in lines:
        print(l)
    
    print("\n" + "="*80)
    if global_threshold:
        print(
            f"ГЛОБАЛЬНАЯ РЕКОМЕНДАЦИЯ:\n"
            f"  • Neo4j предпочтителен для графов от {format_users(global_threshold)} пользователей и выше.\n"
            f"  • PostgreSQL имеет смысл только на очень маленьких графах (< {format_users(global_threshold)})."
        )
    else:
        print("Глобальной точки смены лидера не найдено.")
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

def main():
    print("📂 Загружаю benchmark-файлы из трех папок: poor, medium, rich")
    
    all_data, all_user_counts = load_all_benchmarks()
    
    if not all_data:
        print("❌ Не найдены данные ни в одной из папок.")
        return
    
    print(f"✅ Успешно загружены данные из {len(all_data)} папок")
    
    agg_dict = aggregate_by_dataset_folder(all_data)
    means_dict = compute_means_by_folder(agg_dict)
    common_user_counts = get_common_user_counts(all_user_counts)
    average_means = compute_average_across_folders(means_dict, all_user_counts)
    
    # Анализ и вывод в консоль
    analysis = analyze_and_summarize(average_means, common_user_counts)
    
    # Строим графики
    plot_all_queries_charts(means_dict, average_means, common_user_counts)
    
    print("\n✅ ВСЁ ГОТОВО!")
    print(f"✅ Анализ выполнен для {len(analysis)} запросов")
    print(f"✅ Графики сохранены в папке: {CHARTS_DIR}")

if __name__ == "__main__":
    main()