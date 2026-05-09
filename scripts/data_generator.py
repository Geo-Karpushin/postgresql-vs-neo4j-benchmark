#!/usr/bin/env python3
"""
Генератор/достроитель датасетов для benchmark (оптимизированная версия)

Особенности:
- Если в generated/ уже есть датасет, достраивает его до указанного размера
- Если указанный размер меньше существующего, генерирует с нуля
- Создает отдельные файлы для новых данных (new_users.csv, new_friendships.csv)
- Оптимизировано для скорости: использование векторных операций, эффективная работа с памятью
"""
import sys
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

import argparse
import json
import logging
import os
import secrets
from time import perf_counter
from collections import defaultdict

import numpy as np
import pandas as pd
from tqdm import tqdm

try:
    import polars as pl
    HAVE_POLARS = True
except Exception:
    HAVE_POLARS = False

# ----- config -----
CITIES = ["Moscow", "SPb", "Novosibirsk", "Ekaterinburg", "Kazan"]
CITY_PROBS = np.array([0.2, 0.15, 0.1, 0.1, 0.1], dtype=float)
CITY_PROBS /= CITY_PROBS.sum()
CURRENT_SEED = None
RNG = np.random.default_rng()

def set_seed(seed):
    global CURRENT_SEED, RNG
    CURRENT_SEED = int(seed)
    RNG = np.random.default_rng(CURRENT_SEED)

def rng():
    return RNG

# ----- util -----
def ensure_writable(base_dir="generated"):
    os.makedirs(base_dir, exist_ok=True)
    test_file = os.path.join(base_dir, ".write_test")
    try:
        with open(test_file, "w") as f:
            f.write("ok")
        os.remove(test_file)
    except Exception:
        try:
            os.chmod(base_dir, 0o777)
        except Exception:
            pass
        with open(test_file, "w") as f:
            f.write("ok")
        os.remove(test_file)

def fast_ba_prealloc(n: int, m: int):
    """
    Быстрая реализация BA (Barabási–Albert). Возвращает ориентированные рёбра
    edges_u, edges_v — массивы одинаковой длины, где edge i = (edges_u[i], edges_v[i])
    """
    if n <= m:
        raise ValueError("n must be > m")

    init_nodes = m + 1
    init_edges = init_nodes * (init_nodes - 1) // 2
    est_edges = max(int(m * (n - (m + 1) / 2)), init_edges)

    edges_u = np.empty(est_edges, dtype=np.int64)
    edges_v = np.empty(est_edges, dtype=np.int64)
    e_ptr = 0
    deg = np.zeros(n, dtype=np.int64)

    # initial complete graph of size m+1
    for i in range(init_nodes):
        for j in range(i + 1, init_nodes):
            edges_u[e_ptr] = i
            edges_v[e_ptr] = j
            e_ptr += 1
            deg[i] += 1
            deg[j] += 1

    # reservoir (node repeated deg times)
    reservoir_size = int(2 * est_edges + n * m + 100)
    reservoir = np.empty(reservoir_size, dtype=np.int64)
    r_ptr = 0

    for node in range(init_nodes):
        d = deg[node]
        if d > 0:
            reservoir[r_ptr:r_ptr + d] = node
            r_ptr += d

    random_gen = rng()

    for new_node in tqdm(range(init_nodes, n), desc="Генерация связей"):
        # sample m targets preferentially from reservoir
        if r_ptr >= m:
            targets = random_gen.choice(reservoir[:r_ptr], size=m, replace=False)
        else:
            targets = random_gen.choice(reservoir[:r_ptr], size=m, replace=True)
        # add edges
        edges_u[e_ptr:e_ptr + m] = new_node
        edges_v[e_ptr:e_ptr + m] = targets
        e_ptr += m

        # update degrees and reservoir
        deg[new_node] = m
        for t in targets:
            deg[t] += 1

        # append to reservoir
        if r_ptr + 2 * m > reservoir_size:
            new_size = reservoir_size * 2 + m * 10
            reservoir = np.resize(reservoir, new_size)
            reservoir_size = new_size

        reservoir[r_ptr:r_ptr + m] = new_node
        r_ptr += m
        reservoir[r_ptr:r_ptr + m] = targets
        r_ptr += m

    return edges_u[:e_ptr].copy(), edges_v[:e_ptr].copy()

def load_existing_graph():
    """Загружает существующий граф из папки"""
    out_dir = "generated"
    
    users_path = os.path.join(out_dir, "users.csv")
    friendships_path = os.path.join(out_dir, "friendships.csv")
    
    if not os.path.exists(users_path) or not os.path.exists(friendships_path):
        return None, None, None
    
    try:
        # Загружаем пользователей
        logging.info("Загрузка существующих пользователей...")
        existing_users = pd.read_csv(users_path)
        existing_users_count = len(existing_users)
        
        # Загружаем дружбы в виде массива для быстрой обработки
        logging.info("Загрузка существующих дружб...")
        # Используем low_memory=False для больших файлов
        existing_friendships = pd.read_csv(friendships_path, dtype={'user_id': 'int32', 'friend_id': 'int32'})
        
        # Загружаем метаданные
        metadata_path = os.path.join(out_dir, "metadata.json")
        if os.path.exists(metadata_path):
            with open(metadata_path, 'r') as f:
                metadata = json.load(f)
        else:
            metadata = None
            
        return existing_users, existing_friendships, metadata
        
    except Exception as e:
        logging.warning(f"Не удалось загрузить существующий граф: {e}")
        return None, None, None

def fast_ba_continuation(existing_edges, existing_users_count, n_total, m):
    """
    Быстрая догенерация графа BA на основе существующих рёбер
    Использует векторизованные операции для ускорения
    """
    n_new = n_total - existing_users_count
    
    if n_new <= 0:
        return np.array([], dtype=np.int64), np.array([], dtype=np.int64)
    
    # Используем np.bincount для быстрого подсчета степеней
    if len(existing_edges) > 0:
        # Считаем степени из массива рёбер
        degrees = np.bincount(existing_edges.flatten(), minlength=n_total)
    else:
        degrees = np.zeros(n_total, dtype=np.int64)
    
    # Создаем резервуар на основе степеней
    total_degree = np.sum(degrees[:existing_users_count])
    
    # Создаем резервуар: каждая вершина повторяется degree раз
    reservoir_size = int(total_degree + 2 * n_new * m + 100)
    reservoir = np.empty(reservoir_size, dtype=np.int64)
    r_ptr = 0
    
    # Заполняем резервуар существующими вершинами
    for i in range(existing_users_count):
        d = degrees[i]
        if d > 0:
            reservoir[r_ptr:r_ptr + d] = i
            r_ptr += d
    
    random_gen = rng()
    
    # Предварительное выделение памяти для новых рёбер
    est_new_edges = n_new * m
    new_edges_u = np.empty(est_new_edges, dtype=np.int64)
    new_edges_v = np.empty(est_new_edges, dtype=np.int64)
    e_ptr = 0
    
    # Оптимизация: векторизованное обновление резервуара
    for new_node in tqdm(range(existing_users_count, n_total), desc="Достраивание связей"):
        if r_ptr >= m:
            targets = random_gen.choice(reservoir[:r_ptr], size=m, replace=False)
        else:
            targets = random_gen.choice(reservoir[:r_ptr], size=m, replace=True)
        
        # Добавляем рёбра
        new_edges_u[e_ptr:e_ptr + m] = new_node
        new_edges_v[e_ptr:e_ptr + m] = targets
        e_ptr += m
        
        # Обновляем степени
        degrees[new_node] = m
        # Векторизованное обновление степеней целей
        for t in targets:
            degrees[t] += 1
        
        # Обновляем резервуар
        if r_ptr + 2 * m > reservoir_size:
            # Расширяем резервуар с запасом
            new_size = int(reservoir_size * 1.5 + m * 100)
            reservoir = np.resize(reservoir, new_size)
            reservoir_size = new_size
        
        # Добавляем новый узел m раз
        reservoir[r_ptr:r_ptr + m] = new_node
        r_ptr += m
        
        # Добавляем цели
        reservoir[r_ptr:r_ptr + m] = targets
        r_ptr += m
    
    return new_edges_u[:e_ptr].copy(), new_edges_v[:e_ptr].copy()

def optimize_ba_continuation(existing_edges_df, existing_users_count, n_total, m):
    """
    Оптимизированная догенерация с использованием более эффективных структур данных
    """
    n_new = n_total - existing_users_count
    
    if n_new <= 0:
        return np.array([], dtype=np.int64), np.array([], dtype=np.int64)
    
    # Используем словарь для подсчета степеней (быстрее для разреженных графов)
    degrees = defaultdict(int)
    
    # Быстрый подсчет степеней из DataFrame
    if len(existing_edges_df) > 0:
        # Используем value_counts для быстрого подсчета
        user_counts = existing_edges_df['user_id'].value_counts()
        friend_counts = existing_edges_df['friend_id'].value_counts()
        
        for node, count in user_counts.items():
            degrees[node] += count
        for node, count in friend_counts.items():
            degrees[node] += count
    
    # Преобразуем в массив степеней
    degrees_array = np.zeros(n_total, dtype=np.int64)
    for node, deg in degrees.items():
        if node < n_total:
            degrees_array[node] = deg
    
    # Создаем резервуар на основе степеней
    total_degree = np.sum(degrees_array[:existing_users_count])
    
    # Создаем резервуар: каждая вершина повторяется degree раз
    reservoir_size = int(total_degree + 2 * n_new * m + 10000)
    reservoir = np.empty(reservoir_size, dtype=np.int64)
    r_ptr = 0
    
    # Заполняем резервуар существующими вершинами
    for i in range(existing_users_count):
        d = degrees_array[i]
        if d > 0:
            reservoir[r_ptr:r_ptr + d] = i
            r_ptr += d
    
    random_gen = rng()
    
    # Предварительное выделение памяти для новых рёбер
    est_new_edges = n_new * m
    new_edges_u = np.empty(est_new_edges, dtype=np.int64)
    new_edges_v = np.empty(est_new_edges, dtype=np.int64)
    e_ptr = 0
    
    # Основной цикл догенерации
    for new_node in tqdm(range(existing_users_count, n_total), desc="Достраивание связей"):
        if r_ptr >= m:
            # Выбираем m целей без замены
            idx = random_gen.choice(r_ptr, size=m, replace=False)
            targets = reservoir[idx]
        else:
            # Если резервуар меньше m, выбираем с заменой
            idx = random_gen.choice(r_ptr, size=m, replace=True)
            targets = reservoir[idx]
        
        # Добавляем рёбра
        new_edges_u[e_ptr:e_ptr + m] = new_node
        new_edges_v[e_ptr:e_ptr + m] = targets
        e_ptr += m
        
        # Обновляем степени
        degrees_array[new_node] = m
        # Векторизованное обновление степеней целей
        unique_targets, counts = np.unique(targets, return_counts=True)
        degrees_array[unique_targets] += counts
        
        # Обновляем резервуар
        # Проверяем, нужно ли расширять
        needed_space = r_ptr + 2 * m
        if needed_space > reservoir_size:
            # Расширяем с запасом 50%
            new_size = int(reservoir_size * 1.5 + m * 1000)
            reservoir = np.resize(reservoir, new_size)
            reservoir_size = new_size
        
        # Добавляем новый узел m раз
        reservoir[r_ptr:r_ptr + m] = new_node
        r_ptr += m
        
        # Добавляем цели
        reservoir[r_ptr:r_ptr + m] = targets
        r_ptr += m
    
    return new_edges_u[:e_ptr].copy(), new_edges_v[:e_ptr].copy()

# ----- main writer -----
def generate_or_extend(n_target, avg_friends, chunk_size=1_000_000, use_parquet=False, external_sort=False):
    """
    Генерация или достраивание графа:
      n_target - целевое количество пользователей
      avg_friends - среднее число друзей (приблизительно)
    """
    t0 = perf_counter()
    m = max(1, avg_friends // 2)
    
    # Проверяем существующий граф
    existing_users, existing_friendships, metadata = load_existing_graph()
    
    if existing_users is None or len(existing_users) > n_target:
        # Граф не существует или нужно генерировать с нуля
        logging.info("Генерация графа с нуля")
        return generate_and_save_fresh(n_target, avg_friends, 
                                      chunk_size, use_parquet, external_sort)
    elif len(existing_users) < n_target:
        # Достраиваем существующий граф
        logging.info(f"Достраивание графа: {len(existing_users)} -> {n_target} пользователей")
        return extend_existing_optimized(existing_users, existing_friendships, metadata,
                                        n_target, avg_friends,
                                        chunk_size, use_parquet, external_sort)
    else:
        logging.info(f"Количество существующих пользователей в графе уже совпадает с заданным")
        logging.info(f"Для полной перегенерации графа очистите дирректорию generated и повторите попытку")
        return True


def generate_and_save_fresh(n, avg_friends, chunk_size=1_000_000, use_parquet=False, external_sort=False):
    """Генерация графа с нуля"""
    t0 = perf_counter()
    m = max(1, avg_friends // 2)

    # 1) генерируем ориентированные рёбра BA
    edges_u, edges_v = fast_ba_prealloc(n, m)

    # 2) canonicalize pairs (min, max), remove self-loops
    a = edges_u
    b = edges_v
    u = np.minimum(a, b)
    v = np.maximum(a, b)
    mask = u != v
    u = u[mask]
    v = v[mask]

    # stack as 2-column array for fast unique
    pairs = np.vstack((u, v)).T  # shape (E,2)

    if external_sort:
        raise NotImplementedError("external_sort=True not implemented in this script")
    else:
        # lexsort + unique
        order = np.lexsort((pairs[:,1], pairs[:,0]))
        pairs = pairs[order]
        # now unique rows by comparing adjacent rows
        if pairs.shape[0] == 0:
            unique_pairs = pairs
        else:
            diffs = np.any(pairs[1:] != pairs[:-1], axis=1)
            keep = np.concatenate(([True], diffs))
            unique_pairs = pairs[keep]

    num_pairs = unique_pairs.shape[0]

    # 3) users df
    ids = np.arange(n, dtype=np.int64)
    names = np.array([f"User_{i}" for i in ids], dtype=object)
    random_gen = rng()
    ages = random_gen.integers(18, 70, size=n).astype(np.int64)
    cities = random_gen.choice(CITIES, size=n, p=CITY_PROBS)
    years = random_gen.integers(0, 6, size=n).astype(str).astype(object)
    months = np.char.zfill(random_gen.integers(1, 13, size=n).astype(str), 2).astype(object)
    days = np.char.zfill(random_gen.integers(1, 28, size=n).astype(str), 2).astype(object)
    dates = ("202" + years + "-" + months + "-" + days)

    users_df = pd.DataFrame({
        "user_id": ids,
        "name": names,
        "age": ages,
        "city": cities,
        "registration_date": dates
    })

    # 4) write files
    out_dir = "generated"
    os.makedirs(out_dir, exist_ok=True)
    users_path = os.path.join(out_dir, "users.csv")
    friendships_path = os.path.join(out_dir, "friendships.csv")
    metadata_path = os.path.join(out_dir, "metadata.json")
    
    # Также создаём пути для new_ файлов
    new_users_path = os.path.join(out_dir, "new_users.csv")
    new_friendships_path = os.path.join(out_dir, "new_friendships.csv")

    # Записываем основные файлы
    if use_parquet and HAVE_POLARS:
        pl.from_pandas(users_df).write_parquet(os.path.join(out_dir, "users.parquet"))
        users_df.to_csv(users_path, index=False)
    else:
        users_df.to_csv(users_path, index=False)
    
    # Для нового графа new_ файлы совпадают с основными
    users_df.to_csv(new_users_path, index=False)

    # 5) stream write unique friendships in chunks (one row per undirected edge)
    total = num_pairs
    pbar = tqdm(total=total, desc="friendships.csv", unit="rows", dynamic_ncols=True)
    header = ["user_id", "friend_id", "since"]

    # Открываем оба файла для записи
    with open(friendships_path, "w", encoding="utf-8", newline="") as out_f, \
         open(new_friendships_path, "w", encoding="utf-8", newline="") as new_f:
        
        # write headers
        out_f.write(",".join(header) + "\n")
        new_f.write(",".join(header) + "\n")
        
        # write by chunks
        chunk_st = 0
        while chunk_st < num_pairs:
            chunk_en = min(chunk_st + chunk_size, num_pairs)
            chunk = unique_pairs[chunk_st:chunk_en]
            k = chunk.shape[0]

            # generate dates for this chunk
            years = random_gen.integers(0, 6, size=k).astype(str).astype(object)
            months = np.char.zfill(random_gen.integers(1, 13, size=k).astype(str), 2).astype(object)
            days = np.char.zfill(random_gen.integers(1, 28, size=k).astype(str), 2).astype(object)
            dates = ("202" + years + "-" + months + "-" + days)

            # build lines
            lines_out = []
            lines_new = []
            for i in range(k):
                u0 = int(chunk[i,0]); v0 = int(chunk[i,1])
                since = dates[i]
                line = f"{u0},{v0},{since}\n"
                lines_out.append(line)
                lines_new.append(line)

            out_f.writelines(lines_out)
            new_f.writelines(lines_new)
            pbar.update(k)
            chunk_st = chunk_en
    pbar.close()

    # 6) metadata
    metadata = {
        "num_users": int(n),
        "num_friendships": int(num_pairs),
        "avg_degree": float(2 * num_pairs / n),
        "generated_from_scratch": True,
        "seed": CURRENT_SEED,
    }
    with open(metadata_path, "w", encoding="utf-8") as f:
        json.dump(metadata, f, indent=2)

    logging.info("Сгенерировано с нуля: users: %s, friendships: %s", users_path, friendships_path)
    logging.info("Созданы файлы для вставки: new_users.csv, new_friendships.csv")
    logging.info("done in %.2fs", perf_counter() - t0)
    
    return users_path, friendships_path, new_users_path, new_friendships_path, metadata_path

def extend_existing_optimized(existing_users, existing_friendships, metadata, n_target, avg_friends, 
                            chunk_size=1_000_000, use_parquet=False, external_sort=False):
    """Достраивает существующий граф (оптимизированная версия)"""
    t0 = perf_counter()
    m = max(1, avg_friends // 2)
    
    existing_count = len(existing_users)
    n_new = n_target - existing_count
    
    # Генерируем новые рёбра с продолжением BA (оптимизированная версия)
    logging.info("Генерация новых связей...")
    new_edges_u, new_edges_v = optimize_ba_continuation(
        existing_friendships, existing_count, n_target, m
    )
    
    # Обрабатываем новые рёбра
    if len(new_edges_u) > 0:
        # canonicalize pairs (min, max), remove self-loops
        a = new_edges_u
        b = new_edges_v
        u = np.minimum(a, b)
        v = np.maximum(a, b)
        mask = u != v
        u = u[mask]
        v = v[mask]
        
        # Уникализация новых рёбер
        new_pairs = np.vstack((u, v)).T
        
        if len(new_pairs) > 0:
            order = np.lexsort((new_pairs[:,1], new_pairs[:,0]))
            new_pairs = new_pairs[order]
            if new_pairs.shape[0] > 0:
                diffs = np.any(new_pairs[1:] != new_pairs[:-1], axis=1)
                keep = np.concatenate(([True], diffs))
                new_pairs = new_pairs[keep]
    
    num_new_pairs = new_pairs.shape[0] if len(new_edges_u) > 0 else 0
    
    # Создаём новых пользователей
    random_gen = rng()
    new_ids = np.arange(existing_count, n_target, dtype=np.int64)
    new_names = np.array([f"User_{i}" for i in new_ids], dtype=object)
    new_ages = random_gen.integers(18, 70, size=n_new).astype(np.int64)
    new_cities = random_gen.choice(CITIES, size=n_new, p=CITY_PROBS)
    years = random_gen.integers(0, 6, size=n_new).astype(str)
    months = np.char.zfill(random_gen.integers(1, 13, size=n_new).astype(str), 2)
    days = np.char.zfill(random_gen.integers(1, 28, size=n_new).astype(str), 2)
    new_dates = ("202" + years + "-" + months + "-" + days).astype(object)
    
    new_users_df = pd.DataFrame({
        "user_id": new_ids,
        "name": new_names,
        "age": new_ages,
        "city": new_cities,
        "registration_date": new_dates
    })
    
    # Объединяем старых и новых пользователей
    all_users_df = pd.concat([existing_users, new_users_df], ignore_index=True)
    
    # 4) write files
    out_dir = "generated"
    os.makedirs(out_dir, exist_ok=True)
    users_path = os.path.join(out_dir, "users.csv")
    friendships_path = os.path.join(out_dir, "friendships.csv")
    metadata_path = os.path.join(out_dir, "metadata.json")
    
    # Также создаём пути для new_ файлов
    new_users_path = os.path.join(out_dir, "new_users.csv")
    new_friendships_path = os.path.join(out_dir, "new_friendships.csv")
    
    # Записываем обновлённые основные файлы
    if use_parquet and HAVE_POLARS:
        pl.from_pandas(all_users_df).write_parquet(os.path.join(out_dir, "users.parquet"))
        all_users_df.to_csv(users_path, index=False)
    else:
        all_users_df.to_csv(users_path, index=False)
    
    # Записываем только новых пользователей в new_users.csv
    new_users_df.to_csv(new_users_path, index=False)
    
    # Подготавливаем заголовок для дружб
    header = ["user_id", "friend_id", "since"]
    
    # Открываем файлы для записи
    with open(friendships_path, "w", encoding="utf-8", newline="") as out_f, \
         open(new_friendships_path, "w", encoding="utf-8", newline="") as new_f:
        
        # Записываем заголовки
        out_f.write(",".join(header) + "\n")
        new_f.write(",".join(header) + "\n")
        
        # Записываем существующие дружбы (оптимизированно)
        logging.info("Запись существующих дружб...")
        # Используем to_csv для быстрой записи
        existing_friendships.to_csv(out_f, header=False, index=False)
        
        # Затем записываем новые дружбы
        if num_new_pairs > 0:
            logging.info("Запись новых дружб...")
            total_new = num_new_pairs
            
            # Генерируем все даты сразу
            years = random_gen.integers(0, 6, size=num_new_pairs).astype(str)
            months = np.char.zfill(random_gen.integers(1, 13, size=num_new_pairs).astype(str), 2)
            days = np.char.zfill(random_gen.integers(1, 28, size=num_new_pairs).astype(str), 2)
            all_dates = ("202" + years + "-" + months + "-" + days)
            
            # Записываем чанками
            pbar = tqdm(total=total_new, desc="Новые дружбы", unit="rows", dynamic_ncols=True)
            
            chunk_st = 0
            while chunk_st < num_new_pairs:
                chunk_en = min(chunk_st + chunk_size, num_new_pairs)
                chunk_size_curr = chunk_en - chunk_st
                
                # Получаем чанк пар и соответствующие даты
                chunk_pairs = new_pairs[chunk_st:chunk_en]
                chunk_dates = all_dates[chunk_st:chunk_en]
                
                # Создаём DataFrame для чанка
                chunk_df = pd.DataFrame({
                    'user_id': chunk_pairs[:, 0],
                    'friend_id': chunk_pairs[:, 1],
                    'since': chunk_dates
                })
                
                # Записываем в оба файла
                chunk_df.to_csv(out_f, header=False, index=False, mode='a')
                chunk_df.to_csv(new_f, header=False, index=False, mode='a')
                
                pbar.update(chunk_size_curr)
                chunk_st = chunk_en
            pbar.close()
    
    # Обновляем метаданные
    total_friendships = len(existing_friendships) + num_new_pairs
    metadata = {
        "num_users": int(n_target),
        "num_friendships": int(total_friendships),
        "avg_degree": float(2 * total_friendships / n_target),
        "previous_users": int(existing_count),
        "new_users": int(n_new),
        "previous_friendships": int(len(existing_friendships)),
        "new_friendships": int(num_new_pairs),
        "generated_from_scratch": False,
        "extended": True,
        "seed": CURRENT_SEED,
    }
    
    with open(metadata_path, "w", encoding="utf-8") as f:
        json.dump(metadata, f, indent=2)
    
    logging.info(f"Достроено: {existing_count} -> {n_target} пользователей")
    logging.info(f"Добавлено: {n_new} новых пользователей, {num_new_pairs} новых дружб")
    logging.info("Созданы файлы для вставки в БД: new_users.csv, new_friendships.csv")
    logging.info("done in %.2fs", perf_counter() - t0)
    
    return users_path, friendships_path, new_users_path, new_friendships_path, metadata_path

# ----- CLI -----
def parse_args():
    p = argparse.ArgumentParser(description="Генерация или достраивание графа социальной сети")
    p.add_argument("users", type=int, help="целевое количество пользователей")
    p.add_argument("avg_friends", type=int, help="среднее количество друзей (приблизительно)")
    p.add_argument("--chunk-size", type=int, default=1_000_000, help="размер чанка для записи")
    p.add_argument("--parquet", action="store_true", help="использовать формат Parquet")
    p.add_argument("--external-sort", action="store_true", 
                   help="использовать внешнюю сортировку (для очень больших наборов)")
    p.add_argument("--seed", type=int, default=None,
                   help="Seed генератора. Если не указан, создаётся случайный seed и сохраняется в metadata.json")
    return p.parse_args()

def main():
    args = parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s: %(message)s")
    seed = args.seed if args.seed is not None else secrets.randbits(32)
    set_seed(seed)
    logging.info("Seed генерации: %s", seed)
    ensure_writable("generated")
    
    # Генерируем или достраиваем граф
    generate_or_extend(args.users, args.avg_friends,
                      chunk_size=args.chunk_size,
                      use_parquet=args.parquet,
                      external_sort=args.external_sort)

if __name__ == "__main__":
    main()
