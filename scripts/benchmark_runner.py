import sys
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

import time
import statistics
import json
import psycopg2
from neo4j import GraphDatabase
from pathlib import Path
import random
import math
import argparse
import logging
from collections import deque
from tqdm import tqdm
from typing import Dict, List, Tuple, Optional, Any

# Импортируем базовые запросы и добавляем аналитические
from benchmark_queries import (
    POSTGRES_QUERIES, NEO4J_QUERIES,
    POSTGRES_ANALYTICAL_QUERIES, NEO4J_ANALYTICAL_QUERIES,
    POSTGRES_DEEP_QUERIES, NEO4J_DEEP_QUERIES,
    POSTGRES_NEO4J_ADVANTAGE_QUERIES, NEO4J_NEO4J_ADVANTAGE_QUERIES,
    DEEP_QUERY_PARAM_COUNTS, NEO4J_ADVANTAGE_PARAM_COUNTS,
    ARTICLE_QUERIES,
)

BATCH_SIZE = 1000
ITER_PROGRESS_PRINT_EVERY = 1
MAX_BFS_NEIGHBORS_FETCH = 10000
WARMUP_ITERATIONS = 2

# Таймауты для запросов (секунды)
PG_TIMEOUT_TRANSACTIONAL  = 30    # Транзакционные запросы
PG_TIMEOUT_ANALYTICAL     = 120   # Аналитические full-scan запросы
PG_TIMEOUT_DEEP           = 60    # Deep graph (3-hop, треугольники, …)
PG_TIMEOUT_NEO4J_ADV      = 180   # Neo4j-advantage: 5-hop BFS, mutual-reach 3-hop…

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s: %(message)s"
)
log = logging.getLogger("bench")


class EfficiencyCalculator:
    """Класс для расчета коэффициентов эффективности"""
    
    @staticmethod
    def calculate_efficiency_coefficients(pg_results: Dict, neo_results: Dict) -> Dict:
        """
        Рассчитывает коэффициенты эффективности Neo4j по сравнению с PostgreSQL
        
        Args:
            pg_results: результаты тестов PostgreSQL
            neo_results: результаты тестов Neo4j
            
        Returns:
            Словарь с коэффициентами эффективности
        """
        efficiency_results = {}
        
        # Находим общие запросы
        common_queries = set(pg_results.keys()) & set(neo_results.keys())
        
        for query in common_queries:
            pg_avg = pg_results[query].get("avg_time")
            neo_avg = neo_results[query].get("avg_time")
            
            if pg_avg and neo_avg and pg_avg > 0 and neo_avg > 0:
                # Коэффициент эффективности: во сколько раз Neo4j быстрее
                efficiency = pg_avg / neo_avg
                
                # Процентное улучшение
                improvement_pct = ((pg_avg - neo_avg) / pg_avg) * 100
                
                # Статистическая значимость (простая проверка)
                pg_std = pg_results[query].get("std_time", 0)
                neo_std = neo_results[query].get("std_time", 0)
                significance = "высокая" if abs(pg_avg - neo_avg) > (pg_std + neo_std) else "средняя"
                
                efficiency_results[query] = {
                    "efficiency_coefficient": round(efficiency, 2),
                    "neo4j_faster_times": round(efficiency, 1),
                    "improvement_percentage": round(improvement_pct, 1),
                    "postgres_time_ms": round(pg_avg * 1000, 2),
                    "neo4j_time_ms": round(neo_avg * 1000, 2),
                    "significance": significance,
                    "result_count_pg": pg_results[query].get("avg_results_count", 0),
                    "result_count_neo": neo_results[query].get("avg_results_count", 0)
                }
        
        # Расчет общих коэффициентов
        if efficiency_results:
            avg_efficiency = statistics.mean([v["efficiency_coefficient"] for v in efficiency_results.values()])
            median_efficiency = statistics.median([v["efficiency_coefficient"] for v in efficiency_results.values()])
            max_efficiency = max([v["efficiency_coefficient"] for v in efficiency_results.values()])
            min_efficiency = min([v["efficiency_coefficient"] for v in efficiency_results.values()])
            
            # Подсчет запросов, где Neo4j быстрее
            neo_wins = sum(1 for v in efficiency_results.values() if v["efficiency_coefficient"] > 1)
            pg_wins = sum(1 for v in efficiency_results.values() if v["efficiency_coefficient"] < 1)
            
            efficiency_results["_summary"] = {
                "average_efficiency": round(avg_efficiency, 2),
                "median_efficiency": round(median_efficiency, 2),
                "max_efficiency": round(max_efficiency, 2),
                "min_efficiency": round(min_efficiency, 2),
                "neo4j_wins_count": neo_wins,
                "postgres_wins_count": pg_wins,
                "total_comparisons": len(efficiency_results),
                "overall_winner": "Neo4j" if avg_efficiency > 1 else "PostgreSQL",
                "performance_advantage": f"{abs(avg_efficiency - 1) * 100:.1f}%"
            }
        
        return efficiency_results
    
    @staticmethod
    def print_efficiency_report(efficiency_results: Dict, title: str = ""):
        """Выводит отчет по эффективности в консоль"""
        print("\n" + "="*80)
        if title:
            print(f"ОТЧЕТ ЭФФЕКТИВНОСТИ NEO4J ПО СРАВНЕНИЮ С POSTGRESQL - {title}")
        else:
            print("ОТЧЕТ ЭФФЕКТИВНОСТИ NEO4J ПО СРАВНЕНИЮ С POSTGRESQL")
        print("="*80)
        
        if "_summary" in efficiency_results:
            summary = efficiency_results["_summary"]
            print(f"\n📊 ОБЩИЙ РЕЗУЛЬТАТ:")
            print(f"   Средний коэффициент эффективности: {summary['average_efficiency']:.2f}x")
            print(f"   Neo4j быстрее в {summary['neo4j_wins_count']} из {summary['total_comparisons']} запросов")
            print(f"   PostgreSQL быстрее в {summary['postgres_wins_count']} из {summary['total_comparisons']} запросов")
            print(f"   Общий победитель: {summary['overall_winner']}")
            print(f"   Преимущество производительности: {summary['performance_advantage']}")
            print("-"*80)
        
        print("\n📈 ДЕТАЛЬНЫЕ РЕЗУЛЬТАТЫ ПО ЗАПРОСАМ:")
        print(f"{'Запрос':<30} {'Коэфф.':<10} {'Neo4j быстрее':<15} {'PG (мс)':<10} {'Neo4j (мс)':<12} {'Значимость':<12}")
        print("-"*80)
        
        for query, results in efficiency_results.items():
            if query.startswith("_"):
                continue
                
            coeff = results["efficiency_coefficient"]
            if coeff > 1:
                faster = f"в {coeff:.1f} раз"
                marker = "✅"
            elif coeff == 0:
                faster = "N/A"
                marker = "❌"
            else:
                faster = f"в {1/coeff:.1f} раз" if coeff > 0 else "N/A"
                marker = "⚠️"
            
            print(f"{marker} {query:<28} {coeff:<10.2f} {faster:<15} "
                  f"{results['postgres_time_ms']:<10.1f} {results['neo4j_time_ms']:<12.1f} "
                  f"{results['significance']:<12}")
        
        print("="*80)


class DatabaseMetricsCollector:
    """Класс для сбора метрик базы данных"""
    
    @staticmethod
    def collect_postgres_metrics(conn) -> Dict[str, Any]:
        """Сбор метрик PostgreSQL"""
        metrics = {}
        try:
            with conn.cursor() as cur:
                # Количество пользователей
                cur.execute("SELECT COUNT(*) FROM users")
                metrics["users_count"] = cur.fetchone()[0]
                
                # Количество связей
                cur.execute("SELECT COUNT(*) FROM friendships")
                metrics["friendships_count"] = cur.fetchone()[0]
                
                # Дополнительные метрики
                cur.execute("""
                    SELECT 
                        COUNT(DISTINCT user_id) as users_with_friends,
                        COUNT(DISTINCT friend_id) as unique_friends,
                        AVG(friend_count) as avg_friends_per_user
                    FROM (
                        SELECT 
                            user_id,
                            friend_id,
                            COUNT(*) as friend_count
                        FROM friendships 
                        GROUP BY user_id, friend_id
                    ) user_friend_counts
                """)
                row = cur.fetchone()
                if row:
                    metrics["users_with_friends"] = row[0]
                    metrics["unique_friends"] = row[1]
                    metrics["avg_friends_per_user"] = float(row[2]) if row[2] else 0.0
                
                # Распределение по возрастам
                cur.execute("""
                    SELECT 
                        MIN(age) as min_age,
                        MAX(age) as max_age,
                        AVG(age) as avg_age,
                        PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY age) as median_age
                    FROM users
                """)
                row = cur.fetchone()
                if row:
                    metrics["age_distribution"] = {
                        "min": row[0],
                        "max": row[1],
                        "avg": float(row[2]) if row[2] else 0.0,
                        "median": float(row[3]) if row[3] else 0.0
                    }
                
            log.info(f"📊 PostgreSQL метрики: {metrics['users_count']} пользователей, {metrics['friendships_count']} связей")
        except Exception as e:
            log.warning(f"Не удалось собрать метрики PostgreSQL: {e}")
            metrics = {"users_count": 0, "friendships_count": 0}
        
        return metrics
    
    @staticmethod
    def collect_neo4j_metrics(driver) -> Dict[str, Any]:
        """Сбор метрик Neo4j"""
        metrics = {}
        try:
            with driver.session() as session:
                # Количество узлов и отношений
                result = session.run("""
                    MATCH (u:User)
                    WITH count(u) as user_count
                    MATCH ()-[r:FRIENDS_WITH]->()
                    RETURN user_count, count(r) as friendship_count
                """)
                row = result.single()
                if row:
                    metrics["users_count"] = row["user_count"]
                    metrics["friendships_count"] = row["friendship_count"]
                
                # Средняя степень связности
                result = session.run("""
                    MATCH (u:User)-[r:FRIENDS_WITH]-()
                    WITH u, count(r) as degree
                    RETURN 
                        count(u) as users_with_friends,
                        avg(degree) as avg_degree,
                        min(degree) as min_degree,
                        max(degree) as max_degree
                """)
                row = result.single()
                if row:
                    metrics["avg_friends_per_user"] = float(row["avg_degree"]) if row["avg_degree"] else 0.0
                    metrics["min_friends"] = row["min_degree"]
                    metrics["max_friends"] = row["max_degree"]
                
            log.info(f"📊 Neo4j метрики: {metrics.get('users_count', 0)} пользователей, {metrics.get('friendships_count', 0)} связей")
        except Exception as e:
            log.warning(f"Не удалось собрать метрики Neo4j: {e}")
            metrics = {"users_count": 0, "friendships_count": 0}
        
        return metrics


class UserPairManager:
    """Менеджер для работы с парами пользователей"""
    
    def __init__(self):
        self.user_pairs = {}  # {query_name: [(userA, userB), ...]}
        self.pair_statistics = {
            "total_generated": 0,
            "unique_pairs": 0,
            "generation_time": 0,
            "source": "neo4j"
        }
    
    def generate_user_pairs_with_neo4j(self, driver, query_runs_config, seed=None):
        """
        Генерирует пары пользователей для всех итераций через Neo4j
        
        Args:
            driver: драйвер Neo4j
            query_runs_config: конфигурация запросов и количества итераций
            seed: начальное значение для случайных чисел
        """
        start_time = time.time()
        
        if seed is not None:
            # Используем seed только для инициализации Python random
            random.seed(seed)
            log.info(f"Используется seed: {seed}")
        
        log.info("🎲 Генерация пользовательских пар через Neo4j...")
        
        # Сначала получим список всех пользователей с друзьями для быстрого доступа
        user_pool = self._get_users_with_friends_neo4j(driver)
        
        if not user_pool or len(user_pool) < 2:
            log.error("Недостаточно пользователей с друзьями в Neo4j")
            return False
        
        log.info(f"Найдено {len(user_pool)} пользователей с друзьями")
        
        all_generated_pairs = set()
        
        for query_name, iterations in query_runs_config.items():
            # Пропускаем аналитические запросы - им не нужны пользователи
            if query_name in NEO4J_ANALYTICAL_QUERIES:
                continue
                
            pairs = []
            
            for i in range(iterations):
                # Генерируем уникальную пару для каждой итерации
                max_attempts = 10
                attempt = 0
                
                while attempt < max_attempts:
                    # Выбираем случайного пользователя A из пула
                    userA = random.choice(user_pool)
                    
                    # Для некоторых запросов нужны специфические условия:
                    if query_name == "mutual_friends":
                        # Для mutual_friends ищем пользователя B, который имеет хотя бы одного общего друга с A
                        userB = self._find_user_with_common_friend(driver, userA, user_pool)
                        if userB:
                            pair = (userA, userB)
                            break
                    elif query_name == "shortest_path":
                        # Для shortest_path ищем пользователя B, который не является непосредственным другом A
                        userB = self._find_non_direct_friend(driver, userA, user_pool)
                        if userB:
                            pair = (userA, userB)
                            break
                    else:
                        # Для остальных запросов берем любого другого пользователя
                        candidates = [uid for uid in user_pool if uid != userA]
                        if candidates:
                            userB = random.choice(candidates)
                            pair = (userA, userB)
                            break
                    
                    attempt += 1
                
                if attempt >= max_attempts:
                    # Если не нашли подходящую пару, берем любую
                    candidates = [uid for uid in user_pool if uid != userA]
                    userB = random.choice(candidates) if candidates else (userA + 1 if userA > 1 else 2)
                    pair = (userA, userB)
                
                pairs.append(pair)
                all_generated_pairs.add(pair)
            
            self.user_pairs[query_name] = pairs
            log.debug(f"  {query_name}: {iterations} пар сгенерировано")
        
        # Подсчитываем общую статистику
        self.pair_statistics["total_generated"] = sum(len(pairs) for pairs in self.user_pairs.values())
        self.pair_statistics["unique_pairs"] = len(all_generated_pairs)
        self.pair_statistics["generation_time"] = time.time() - start_time
        
        log.info(f"✅ Сгенерировано {self.pair_statistics['total_generated']} пар пользователей "
                f"({self.pair_statistics['unique_pairs']} уникальных) за {self.pair_statistics['generation_time']:.2f} сек")
        return True
    
    def _get_users_with_friends_neo4j(self, driver):
        """Получает список пользователей, у которых есть друзья"""
        try:
            with driver.session() as session:
                result = session.run("""
                    MATCH (u:User)-[:FRIENDS_WITH]-()
                    RETURN DISTINCT u.user_id as user_id
                    LIMIT 10000;
                """)
                users = [record["user_id"] for record in result]
                return users
        except Exception as e:
            log.error(f"Ошибка получения пользователей из Neo4j: {e}")
            return []
    
    def _find_user_with_common_friend(self, driver, userA, user_pool):
        """Находит пользователя, который имеет общего друга с userA"""
        try:
            with driver.session() as session:
                # Ищем пользователей, у которых есть общий друг с userA
                result = session.run("""
                    MATCH (a:User {user_id: $userA})-[:FRIENDS_WITH]-(f:User)-[:FRIENDS_WITH]-(b:User)
                    WHERE a <> b
                    AND NOT (a)-[:FRIENDS_WITH]-(b)
                    RETURN DISTINCT b.user_id as user_id
                    LIMIT 20
                """, userA=userA)
                
                candidates = [record["user_id"] for record in result]
                
                # Фильтруем кандидатов по user_pool
                candidates = [uid for uid in candidates if uid in user_pool]
                
                if candidates:
                    return random.choice(candidates)
                return None
        except Exception as e:
            log.debug(f"Ошибка поиска пользователя с общим другом: {e}")
            return None
    
    def _find_non_direct_friend(self, driver, userA, user_pool):
        """Находит пользователя, который не является непосредственным другом userA"""
        try:
            with driver.session() as session:
                # Получаем непосредственных друзей userA
                result = session.run("""
                    MATCH (a:User {user_id: $userA})-[:FRIENDS_WITH]-(f:User)
                    RETURN f.user_id as friend_id
                """, userA=userA)
                
                direct_friends = set(record["friend_id"] for record in result)
                
                # Ищем пользователя, который не является другом и есть в пуле
                candidates = [uid for uid in user_pool if uid != userA and uid not in direct_friends]
                
                if candidates:
                    return random.choice(candidates)
                return None
        except Exception as e:
            log.debug(f"Ошибка поиска непрямого друга: {e}")
            return None
    
    def get_user_pair(self, query_name, iteration):
        """Возвращает пару пользователей для конкретного запроса и итерации"""
        if query_name not in self.user_pairs:
            return 1, 2  # Значения по умолчанию
        if iteration < len(self.user_pairs[query_name]):
            return self.user_pairs[query_name][iteration]
        return 1, 2


class BenchmarkRunner:
    def __init__(
        self,
        dataset="unknown",
        config=None,
        docker_config="medium",
        count_only=False,
        measure_compute=False,
        seed=None,
    ):
        self.dataset = dataset
        self.docker_config = docker_config
        # count_only=True: замеряем только время вычисления (оборачиваем в COUNT(*)),
        # без передачи строк клиенту — позволяет отделить latency БД от сетевой задержки
        self.count_only = count_only
        self.measure_compute = measure_compute
        self.seed = seed

        # Конфигурация тестов
        self.query_runs_config = config or {}
        if not self.query_runs_config:
            self.query_runs_config = self._get_default_query_config()

        log.info(f"Конфигурация запуска запросов: {self.query_runs_config}")
        log.info(f"Режим count_only: {count_only}")
        log.info(f"Дополнительный compute/profiling замер: {measure_compute}")
        log.info(f"Seed запуска: {seed}")

        self.database_metrics = {}
        self.results = {
            "postgres": {},
            "neo4j": {},
            "efficiency": {},
            "metadata": {
                "dataset": dataset,
                "docker_config": docker_config,
                "timestamp": time.time(),
                "seed": seed,
                "count_only": count_only,
                "measure_compute": measure_compute,
                "database_metrics": {},
                "testing_methodology": {
                    "user_selection": "neo4j_generated_same_pairs_both_dbs",
                    "cache_avoidance": "different_pairs_per_iteration",
                    "warmup_iterations": WARMUP_ITERATIONS,
                    "user_pair_generation": "neo4j_optimized",
                    "count_only_mode": count_only,
                    "compute_profiling_mode": measure_compute,
                    "reported_time_model": "avg_time=end_to_end_full_fetch; ttfr=time_to_first_row; tail_after_first=avg_time-ttfr"
                }
            }
        }
        self.efficiency_calculator = EfficiencyCalculator()
        self.metrics_collector = DatabaseMetricsCollector()
        self.user_pair_manager = UserPairManager()

    def _get_default_query_config(self):
        """Возвращает конфигурацию запросов по умолчанию"""
        default_config = {
            "friends_of_friends": 20,
            "friend_recommendations": 20,
            "cohort_analysis": 6,
            "shortest_path_length": 3,
            "bfs_5hop": 3,
            "mutual_reachable_3hop": 3,
        }
        return {q: default_config[q] for q in ARTICLE_QUERIES if q in default_config}

    def _get_pg_timeout(self, qn: str) -> int:
        """Возвращает statement_timeout (мс) для PostgreSQL запроса по его имени."""
        if qn in POSTGRES_ANALYTICAL_QUERIES:
            return PG_TIMEOUT_ANALYTICAL * 1000
        if qn in POSTGRES_NEO4J_ADVANTAGE_QUERIES:
            return PG_TIMEOUT_NEO4J_ADV * 1000
        if qn in POSTGRES_DEEP_QUERIES:
            return PG_TIMEOUT_DEEP * 1000
        return PG_TIMEOUT_TRANSACTIONAL * 1000

    def connect_postgres(self, connect_timeout=5):
        try:
            return psycopg2.connect(
                host="localhost", port=5434, database="benchmark",
                user="postgres", password="password",
                connect_timeout=connect_timeout
            )
        except Exception as e:
            log.error("❌ PG connect: %s", e)
            return None

    def connect_neo4j(self):
        try:
            driver = GraphDatabase.driver(
                "bolt://localhost:7687",
                auth=("neo4j", "password"),
                # Suppress INFO/PERFORMANCE notifications — they are verbose and
                # clutter the benchmark log. Only WARNING/ERROR are relevant here.
                notifications_min_severity="WARNING",
            )
            return driver
        except TypeError:
            # Older driver versions don't support notifications_min_severity
            driver = GraphDatabase.driver(
                "bolt://localhost:7687",
                auth=("neo4j", "password")
            )
            return driver
        except Exception as e:
            log.error("❌ Neo4j connect: %s", e)
            return None

    def collect_database_metrics(self):
        """Сбор метрик баз данных"""
        log.info("📊 Сбор метрик баз данных...")
        
        # Сбор метрик PostgreSQL
        pg_conn = self.connect_postgres()
        if pg_conn:
            self.database_metrics["postgres"] = self.metrics_collector.collect_postgres_metrics(pg_conn)
            pg_conn.close()
        
        # Сбор метрик Neo4j
        neo_driver = self.connect_neo4j()
        if neo_driver:
            self.database_metrics["neo4j"] = self.metrics_collector.collect_neo4j_metrics(neo_driver)
            neo_driver.close()
        
        # Сохраняем метрики в результаты
        self.results["metadata"]["database_metrics"] = self.database_metrics
        
        log.info("✅ Метрики баз данных собраны")

    def validate_database_metrics(self) -> bool:
        """Проверяет, что обе БД содержат один и тот же непустой датасет."""
        pg = self.database_metrics.get("postgres", {})
        neo = self.database_metrics.get("neo4j", {})

        pg_users = pg.get("users_count", 0)
        pg_friendships = pg.get("friendships_count", 0)
        neo_users = neo.get("users_count", 0)
        neo_friendships = neo.get("friendships_count", 0)

        if not pg or not neo:
            log.error("❌ Не удалось собрать метрики обеих БД: PG=%s Neo4j=%s", bool(pg), bool(neo))
            return False

        if pg_users <= 0 or pg_friendships <= 0:
            log.error(
                "❌ PostgreSQL пустой перед бенчмарком: users=%s, friendships=%s. "
                "Результаты были бы недействительными.",
                pg_users,
                pg_friendships,
            )
            return False

        if neo_users <= 0 or neo_friendships <= 0:
            log.error(
                "❌ Neo4j пустой перед бенчмарком: users=%s, friendships=%s. "
                "Результаты были бы недействительными.",
                neo_users,
                neo_friendships,
            )
            return False

        if pg_users != neo_users or pg_friendships != neo_friendships:
            log.error(
                "❌ Размеры датасетов в БД не совпадают: "
                "PG users=%s friendships=%s; Neo4j users=%s friendships=%s",
                pg_users,
                pg_friendships,
                neo_users,
                neo_friendships,
            )
            return False

        return True

    def generate_user_pairs(self, seed=None):
        """Генерирует пары пользователей для всех тестов через Neo4j"""
        log.info("🎲 Генерация пользовательских пар через Neo4j...")
        
        neo_driver = self.connect_neo4j()
        if not neo_driver:
            log.error("Не удалось подключиться к Neo4j для генерации пар")
            return False
        
        success = self.user_pair_manager.generate_user_pairs_with_neo4j(
            neo_driver, 
            self.query_runs_config,
            seed
        )
        
        neo_driver.close()
        
        if success:
            # Сохраняем информацию о парах в метаданные
            pair_stats = {}
            for query_name, pairs in self.user_pair_manager.user_pairs.items():
                pair_stats[query_name] = {
                    "total_pairs": len(pairs),
                    "unique_pairs": len(set(pairs)),
                    "sample_pairs": pairs[:3]  # Примеры первых пар
                }
            
            # Добавляем общую статистику
            pair_stats["_statistics"] = self.user_pair_manager.pair_statistics
            
            self.results["metadata"]["user_pairs"] = pair_stats
            log.info("✅ Пары пользователей сгенерированы через Neo4j")
            return True
        else:
            log.error("❌ Не удалось сгенерировать пары пользователей")
            return False

    def _wrap_pg_count_only(self, sql: str) -> str:
        """Оборачивает SQL в COUNT(*) для режима count_only (только время вычисления)."""
        return f"SELECT COUNT(*) AS _cnt FROM ({sql}) AS _benchmark_subq"

    def _wrap_neo_count_only(self, query: str) -> str:
        """Заменяет ПОСЛЕДНИЙ RETURN в Cypher на RETURN count(*) AS _cnt.

        Жадный `(.*)` поглощает всё до последнего вхождения RETURN,
        что корректно обрабатывает вложенные блоки CALL { RETURN … }.
        """
        import re
        stripped = query.strip().rstrip(';').rstrip()
        # Жадный захват до последнего RETURN
        pattern = r'(?is)(.*)\bRETURN\b.+$'
        replaced = re.sub(pattern, r'\1RETURN count(*) AS _cnt', stripped)
        return replaced

    # ─────────────────────────────────────────────────────────────────────────
    # POSTGRESQL BENCHMARKS
    # ─────────────────────────────────────────────────────────────────────────

    def run_postgres_benchmarks(self):
        """Запуск запросов PostgreSQL.

        Особенности:
        - Поддержка всех категорий запросов: транзакционные, аналитические,
          deep-graph, neo4j-advantage
        - statement_timeout per query (предотвращает зависание)
        - count_only режим (оборачивает запросы в COUNT(*))
        - Двойной хронометраж: TTFR (time-to-first-result) + full-time
          TTFR = время до получения первой строки (fetchone)
          full  = время до получения всех строк (исчерпание курсора)
        - Graceful timeout-skip (не прерывает весь бенчмарк)
        """
        conn = self.connect_postgres()
        if conn is None:
            log.error("PG недоступен")
            return False

        all_postgres_queries = {
            **POSTGRES_QUERIES,
            **POSTGRES_ANALYTICAL_QUERIES,
            **POSTGRES_DEEP_QUERIES,
            **POSTGRES_NEO4J_ADVANTAGE_QUERIES,
        }

        for qn in self.query_runs_config:
            if qn not in all_postgres_queries:
                continue

            qi = all_postgres_queries[qn]
            iterations  = self.query_runs_config.get(qn, 1)
            desc        = qi.get("description", "")
            sql         = qi["query"]

            if self.count_only:
                sql  = self._wrap_pg_count_only(sql)
                desc = f"[count-only] {desc}"

            timeout_ms = self._get_pg_timeout(qn)
            pbar = tqdm(total=iterations, desc=f"PG {qn} ({iterations})", ncols=100)

            full_times  = []   # Полное время (все строки получены)
            ttfr_times  = []   # Time-to-first-result (первая строка)
            result_counts = []
            timeout_hits  = 0

            for i in range(iterations):
                try:
                    params = (
                        [] if qn in POSTGRES_ANALYTICAL_QUERIES
                        else self._build_pg_params(
                            qn, *self.user_pair_manager.get_user_pair(qn, i)
                        )
                    )

                    try:
                        conn.rollback()
                    except Exception:
                        pass

                    t0 = time.perf_counter()

                    with conn.cursor() as cur:
                        cur.execute(f"SET LOCAL statement_timeout = {timeout_ms};")
                        cur.execute(sql, params)

                        # ── TTFR: время до первой строки ─────────────────
                        first_row = cur.fetchone()
                        t_ttfr = time.perf_counter()

                        # ── FULL: дочитываем оставшиеся строки ───────────
                        count = 1 if first_row is not None else 0
                        while True:
                            batch = cur.fetchmany(500)
                            if not batch:
                                break
                            count += len(batch)

                    t_full = time.perf_counter()

                    if i >= WARMUP_ITERATIONS:
                        ttfr_times.append(t_ttfr - t0)
                        full_times.append(t_full - t0)
                    result_counts.append(count)

                except psycopg2.errors.QueryCanceled:
                    timeout_hits += 1
                    log.warning(f"PG {qn} итер.{i+1}: TIMEOUT ({timeout_ms}ms) — пропуск")
                    try:
                        conn.rollback()
                    except Exception:
                        pass

                except Exception as e:
                    log.error(f"PG {qn} ошибка (итер.{i+1}): {e}")
                    try:
                        conn.close()
                    except Exception:
                        pass
                    conn = self.connect_postgres()
                    if conn is None:
                        log.error("Не удалось восстановить соединение PG")
                        pbar.close()
                        return False

                pbar.update(1)

            pbar.close()

            if timeout_hits:
                log.warning(f"PG {qn}: {timeout_hits}/{iterations} итераций — таймаут")

            # ── COMPUTE-ONLY: EXPLAIN ANALYZE (server-side, без передачи строк) ──
            compute_times = []
            if full_times and self.measure_compute and not self.count_only:
                explain_sql = f"EXPLAIN (ANALYZE, TIMING ON, FORMAT JSON) {sql}"
                n_explain = min(3, max(1, len(full_times)))
                for j in range(n_explain):
                    try:
                        conn.rollback()
                        exp_params = (
                            [] if qn in POSTGRES_ANALYTICAL_QUERIES
                            else self._build_pg_params(
                                qn, *self.user_pair_manager.get_user_pair(qn, j)
                            )
                        )
                        with conn.cursor() as cur:
                            cur.execute(f"SET LOCAL statement_timeout = {timeout_ms * 3};")
                            cur.execute(explain_sql, exp_params)
                            plan_raw = cur.fetchone()[0]
                            # psycopg2 возвращает EXPLAIN FORMAT JSON как строку TEXT
                            plan = json.loads(plan_raw) if isinstance(plan_raw, str) else plan_raw
                            exec_ms = plan[0]["Execution Time"]  # мс (server-side)
                            compute_times.append(exec_ms / 1000.0)  # → секунды
                    except Exception as e:
                        log.debug(f"PG EXPLAIN ANALYZE {qn} iter{j}: {e}")

            avg_cnt = sum(result_counts) / len(result_counts) if result_counts else 0
            self.results["postgres"][qn] = self._pack_result(
                desc, full_times, avg_cnt, iterations,
                timeout_hits=timeout_hits, ttfr_times=ttfr_times,
                compute_times=compute_times,
            )

        try:
            conn.close()
        except Exception:
            pass

        return True

    # ─────────────────────────────────────────────────────────────────────────
    # NEO4J BENCHMARKS
    # ─────────────────────────────────────────────────────────────────────────

    def run_neo4j_benchmarks(self):
        """Запуск запросов Neo4j.

        Особенности:
        - Поддержка всех категорий: транзакционные, аналитические,
          deep-graph, neo4j-advantage
        - count_only режим
        - Двойной хронометраж:
            TTFR = result_available_after из ResultSummary (server-side, мс)
                   Это время на сервере до того, как первая запись была
                   готова к передаче клиенту — чистое compute-время.
            full  = время Python от run() до последней записи
        """
        driver = self.connect_neo4j()
        if driver is None:
            log.error("Neo4j недоступен")
            return False

        all_neo4j_queries = {
            **NEO4J_QUERIES,
            **NEO4J_ANALYTICAL_QUERIES,
            **NEO4J_DEEP_QUERIES,
            **NEO4J_NEO4J_ADVANTAGE_QUERIES,
        }

        for qn in self.query_runs_config:
            if qn not in all_neo4j_queries:
                continue

            qi         = all_neo4j_queries[qn]
            iterations = self.query_runs_config.get(qn, 1)
            query      = qi["query"]
            desc       = qi.get("description", "")

            if self.count_only:
                query = self._wrap_neo_count_only(query)
                desc  = f"[count-only] {desc}"

            pbar = tqdm(total=iterations, desc=f"Neo4j {qn}", ncols=100)
            full_times   = []
            ttfr_times   = []   # server-side result_available_after (сек)
            result_counts = []

            session = driver.session()

            for i in range(iterations):
                try:
                    params = (
                        {} if qn in NEO4J_ANALYTICAL_QUERIES
                        else self._build_neo_params(
                            qn, *self.user_pair_manager.get_user_pair(qn, i)
                        )
                    )

                    t0 = time.perf_counter()

                    # Запускаем запрос и собираем все записи
                    result  = session.run(query, params)
                    records = list(result)         # materialize → triggers full fetch
                    summary = result.consume()     # получаем сводку с timing

                    t_full = time.perf_counter()

                    # ── Server-side TTFR ──────────────────────────────────
                    # result_available_after: мс от получения запроса сервером
                    # до момента, когда первая запись стала доступна клиенту.
                    # -1 означает «не поддерживается» (старый драйвер или сервер).
                    raf_ms = getattr(summary, "result_available_after", -1)
                    if raf_ms is not None and raf_ms >= 0:
                        ttfr_s = raf_ms / 1000.0
                    else:
                        ttfr_s = None  # Недоступно — не записываем

                    count = len(records)
                    result_counts.append(count)

                    if i >= WARMUP_ITERATIONS:
                        full_times.append(t_full - t0)
                        if ttfr_s is not None:
                            ttfr_times.append(ttfr_s)

                except Exception as e:
                    log.error("Neo4j %s ошибка (итер.%d): %s", qn, i + 1, e)

                pbar.update(1)

            pbar.close()

            # ── COMPUTE-ONLY: COUNT-wrapper (сервер считает, клиент получает 1 строку) ──
            compute_times = []
            if full_times and self.measure_compute and not self.count_only:
                count_query = self._wrap_neo_count_only(query)
                n_compute = min(3, max(1, len(full_times)))
                for j in range(n_compute):
                    try:
                        params_c = (
                            {} if qn in NEO4J_ANALYTICAL_QUERIES
                            else self._build_neo_params(
                                qn, *self.user_pair_manager.get_user_pair(qn, j)
                            )
                        )
                        t0_c = time.perf_counter()
                        result_c = session.run(count_query, params_c)
                        list(result_c)
                        compute_times.append(time.perf_counter() - t0_c)
                    except Exception as e:
                        log.debug(f"Neo4j compute-only {qn} iter{j}: {e}")

            session.close()

            avg_cnt = sum(result_counts) / len(result_counts) if result_counts else 0
            self.results["neo4j"][qn] = self._pack_result(
                desc, full_times, avg_cnt, iterations, ttfr_times=ttfr_times,
                compute_times=compute_times,
            )
        
        driver.close()
        return True

    def _build_pg_params(self, qn, A, B):
        # Базовые транзакционные запросы
        if qn == "simple_friends":
            return [A, A]
        if qn == "friends_of_friends":
            return [A, A, A, A]
        if qn == "mutual_friends":
            return [A, A, A, B, B, B]
        if qn == "friend_recommendations":
            return [A, A, A, A]
        if qn == "shortest_path":
            return [A, A, B]
        # Deep graph запросы
        if qn == "deep_traversal_3hop":
            return [A, A, A, A]          # WHERE user_id=%s OR friend_id=%s … WHERE neighbor != %s
        if qn == "triangle_count":
            return [A, A, A]             # CASE user_id=%s … WHERE user_id=%s OR friend_id=%s
        if qn == "shortest_path_length":
            return [A, B]                # двусторонний BFS: старт A, старт B
        if qn == "jaccard_similarity":
            return [A, A, A, B, B, B]    # a_friends × 3, b_friends × 3
        # Neo4j-advantage запросы
        if qn == "bfs_5hop":
            return [A, A, A, A]          # reach: CASE %s, WHERE %s OR %s … WHERE neighbor != %s
        if qn == "path_count_3hop":
            return [A, A, A, A, B, A]    # hop1×3, hop2: !=A, hop3: =B, !=A
        if qn == "ego_density":
            return [A, A, A]             # CASE %s, WHERE %s OR %s
        if qn == "mutual_reachable_3hop":
            return [A, A, A, B, B, B, A, B]  # reach_a×3, reach_b×3, WHERE !=A !=B
        return []

    def _build_neo_params(self, qn, A, B):
        # Базовые транзакционные запросы
        if qn == "simple_friends":
            return {"user_id": A}
        if qn == "friends_of_friends":
            return {"user_id": A}
        if qn == "mutual_friends":
            return {"userA": A, "userB": B}
        if qn == "friend_recommendations":
            return {"user_id": A}
        if qn == "shortest_path":
            return {"userA": A, "userB": B}
        # Deep graph запросы
        if qn == "deep_traversal_3hop":
            return {"user_id": A}
        if qn == "triangle_count":
            return {"user_id": A}
        if qn == "shortest_path_length":
            return {"userA": A, "userB": B}
        if qn == "jaccard_similarity":
            return {"userA": A, "userB": B}
        # Neo4j-advantage запросы
        if qn == "bfs_5hop":
            return {"user_id": A}
        if qn == "path_count_3hop":
            return {"userA": A, "userB": B}
        if qn == "ego_density":
            return {"user_id": A}
        if qn == "mutual_reachable_3hop":
            return {"userA": A, "userB": B}
        return {}

    def _pack_result(self, desc, times, avg_count, iterations, timeout_hits=0, ttfr_times=None, compute_times=None):
        """Упаковывает результаты замеров в словарь.

        Args:
            desc:           описание запроса
            times:          список времён полного выполнения (секунды), без warmup
            avg_count:      среднее кол-во строк в результате
            iterations:     полное число итераций (включая warmup)
            timeout_hits:   кол-во таймаутов
            ttfr_times:     список времён до первой строки (секунды), без warmup.
                            Для Neo4j — server-side result_available_after / 1000.
                            Для PG    — время до fetchone().
                            None / [] → поле не добавляется в результат.
            compute_times:  server-side compute-only время (без передачи строк клиенту).
                            PG  — из EXPLAIN (ANALYZE, TIMING ON) "Execution Time" / 1000.
                            Neo4j — время выполнения COUNT-wrapper запроса.
                            None / [] → поле не добавляется в результат.
        """
        base = {
            "description": desc,
            "iterations": iterations,
            "avg_results_count": avg_count,
        }
        if timeout_hits > 0:
            base["timeout_hits"] = timeout_hits

        if not times:
            result = {
                **base,
                "times": [],
                "min_time": None,
                "max_time": None,
                "avg_time": None,
                "std_time": None,
            }
        else:
            result = {
                **base,
                "times": times,
                "min_time": min(times),
                "max_time": max(times),
                "avg_time": statistics.mean(times),
                "std_time": statistics.stdev(times) if len(times) > 1 else 0.0,
                "avg_results_count": avg_count,
            }

        # ── TTFR (Time To First Result) ───────────────────────────────────────
        if ttfr_times:
            result["ttfr_times"] = ttfr_times
            result["ttfr_avg"]   = statistics.mean(ttfr_times)
            result["ttfr_min"]   = min(ttfr_times)
            result["ttfr_max"]   = max(ttfr_times)
            result["ttfr_std"]   = statistics.stdev(ttfr_times) if len(ttfr_times) > 1 else 0.0
            if result.get("avg_time") is not None:
                tail = [max(0.0, full - ttfr) for full, ttfr in zip(times, ttfr_times)]
                if tail:
                    result["tail_after_first_times"] = tail
                    result["tail_after_first_avg"] = statistics.mean(tail)
                    result["tail_after_first_min"] = min(tail)
                    result["tail_after_first_max"] = max(tail)
                    result["tail_after_first_std"] = statistics.stdev(tail) if len(tail) > 1 else 0.0

        # ── COMPUTE (server-side, без передачи строк) ─────────────────────────
        if compute_times:
            result["compute_times"] = compute_times
            result["compute_avg"]   = statistics.mean(compute_times)
            result["compute_min"]   = min(compute_times)
            result["compute_max"]   = max(compute_times)
            result["compute_std"]   = statistics.stdev(compute_times) if len(compute_times) > 1 else 0.0

        return result

    def calculate_efficiency(self):
        """Расчет коэффициентов эффективности для всех запросов"""
        log.info("📊 Расчет коэффициентов эффективности...")
        
        common_queries = set(self.results["postgres"].keys()) & set(self.results["neo4j"].keys())
        
        if not common_queries:
            log.error("❌ Нет общих запросов для сравнения!")
            log.error(f"PostgreSQL выполнил: {list(self.results['postgres'].keys())}")
            log.error(f"Neo4j выполнил: {list(self.results['neo4j'].keys())}")
            return
        
        self.results["efficiency"] = self.efficiency_calculator.calculate_efficiency_coefficients(
            self.results["postgres"],
            self.results["neo4j"]
        )
        
        # Вывод отчета в консоль
        if self.results["efficiency"]:
            self.efficiency_calculator.print_efficiency_report(self.results["efficiency"], "ВСЕ ЗАПРОСЫ")
        else:
            print("\n⚠️  Не удалось рассчитать коэффициенты эффективности")

    def save_results(self, output_path):
        """Сохранение результатов в JSON файл"""
        output_path = Path(output_path)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        
        # Добавляем информацию о размере выборки в метаданные из собранных метрик
        self._add_dataset_size_to_metadata()
        
        # Добавляем конфигурацию в метаданные
        self.results["metadata"]["config"] = {
            "query_runs": self.query_runs_config
        }
        
        # Сохраняем JSON
        with open(output_path, "w", encoding="utf-8") as f:
            json.dump(self.results, f, ensure_ascii=False, indent=2)
        log.info("💾 Результаты сохранены: %s", output_path)
        
        return output_path
    
    def _add_dataset_size_to_metadata(self):
        """Добавляет информацию о размере выборки в метаданные"""
        pg_metrics = self.database_metrics.get("postgres", {})
        neo_metrics = self.database_metrics.get("neo4j", {})
        if (
            pg_metrics.get("users_count", 0) > 0
            and pg_metrics.get("friendships_count", 0) > 0
        ):
            pg_metrics = self.database_metrics["postgres"]
            self.results["metadata"]["dataset_size"] = {
                "users_count": pg_metrics.get("users_count", 0),
                "friendships_count": pg_metrics.get("friendships_count", 0),
                "avg_friends_per_user": pg_metrics.get("avg_friends_per_user", 0),
                "source": "postgres"
            }
        elif (
            neo_metrics.get("users_count", 0) > 0
            and neo_metrics.get("friendships_count", 0) > 0
        ):
            neo_metrics = self.database_metrics["neo4j"]
            self.results["metadata"]["dataset_size"] = {
                "users_count": neo_metrics.get("users_count", 0),
                "friendships_count": neo_metrics.get("friendships_count", 0),
                "avg_friends_per_user": neo_metrics.get("avg_friends_per_user", 0),
                "source": "neo4j"
            }
        else:
            self.results["metadata"]["dataset_size"] = {
                "users_count": 0,
                "friendships_count": 0,
                "avg_friends_per_user": 0,
                "source": "unknown"
            }

    def print_summary_report(self):
        """Вывод сводного отчета по всем тестам"""
        print("\n" + "="*80)
        print("📊 СВОДНЫЙ ОТЧЕТ ПО РЕЗУЛЬТАТАМ ТЕСТИРОВАНИЯ")
        print("="*80)
        
        # Методология тестирования
        methodology = self.results["metadata"]["testing_methodology"]
        print(f"\n🔬 МЕТОДОЛОГИЯ ТЕСТИРОВАНИЯ:")
        print(f"   • Выбор пользователей: {methodology['user_selection']}")
        print(f"   • Избегание кеширования: {methodology['cache_avoidance']}")
        print(f"   • Итераций прогрева: {methodology['warmup_iterations']}")
        print(f"   • Генерация пар: {methodology['user_pair_generation']}")
        
        # Информация о пользовательских парах
        if "user_pairs" in self.results["metadata"]:
            stats = self.results["metadata"]["user_pairs"].get("_statistics", {})
            print(f"   • Всего пар: {stats.get('total_generated', 0)}")
            print(f"   • Уникальных пар: {stats.get('unique_pairs', 0)}")
            print(f"   • Время генерации: {stats.get('generation_time', 0):.2f} сек")
            print(f"   • Источник генерации: {stats.get('source', 'unknown')}")
        
        # Информация о наборе данных
        dataset_size = self.results["metadata"].get("dataset_size", {})
        print(f"\n📈 РАЗМЕР НАБОРА ДАННЫХ (фактический):")
        print(f"   • Пользователей: {dataset_size.get('users_count', 0):,}")
        print(f"   • Связей: {dataset_size.get('friendships_count', 0):,}")
        print(f"   • Среднее количество друзей: {dataset_size.get('avg_friends_per_user', 0):.1f}")
        
        # Конфигурация тестирования
        print(f"\n⚙️  КОНФИГУРАЦИЯ ТЕСТИРОВАНИЯ:")
        for query, iterations in self.query_runs_config.items():
            print(f"   • {query}: {iterations} итераций")
        
        # Сводка по всем запросов
        if self.results["efficiency"] and "_summary" in self.results["efficiency"]:
            summary = self.results["efficiency"]["_summary"]
            print(f"\n🎯 ОБЩАЯ СВОДКА:")
            print(f"   • Средний коэффициент: {summary['average_efficiency']:.2f}x")
            print(f"   • Neo4j быстрее в: {summary['neo4j_wins_count']}/{summary['total_comparisons']} запросов")
            print(f"   • PostgreSQL быстрее в: {summary['postgres_wins_count']}/{summary['total_comparisons']} запросов")
            print(f"   • Общий победитель: {summary['overall_winner']}")
            print(f"   • Преимущество: {summary['performance_advantage']}")
        
        # Разделение на графовые и аналитические запросы
        graph_queries = set(POSTGRES_QUERIES.keys()) & set(NEO4J_QUERIES.keys())
        analytical_queries = set(POSTGRES_ANALYTICAL_QUERIES.keys()) & set(NEO4J_ANALYTICAL_QUERIES.keys())
        
        # Группировка результатов по типам запросов
        graph_results = {k: v for k, v in self.results["efficiency"].items() 
                        if k in graph_queries and not k.startswith("_")}
        analytical_results = {k: v for k, v in self.results["efficiency"].items() 
                            if k in analytical_queries and not k.startswith("_")}
        
        if graph_results:
            avg_graph = statistics.mean([r["efficiency_coefficient"] for r in graph_results.values()])
            print(f"\n🔗 ГРАФОВЫЕ ЗАПРОСЫ ({len(graph_results)}):")
            print(f"   • Средний коэффициент: {avg_graph:.2f}x")
            neo_wins = sum(1 for r in graph_results.values() if r["efficiency_coefficient"] > 1)
            print(f"   • Neo4j быстрее в: {neo_wins}/{len(graph_results)} запросов")
        
        if analytical_results:
            avg_analytical = statistics.mean([r["efficiency_coefficient"] for r in analytical_results.values()])
            print(f"\n📊 АНАЛИТИЧЕСКИЕ ЗАПРОСЫ ({len(analytical_results)}):")
            print(f"   • Средний коэффициент: {avg_analytical:.2f}x")
            neo_wins = sum(1 for r in analytical_results.values() if r["efficiency_coefficient"] > 1)
            print(f"   • Neo4j быстрее в: {neo_wins}/{len(analytical_results)} запросов")
        
        print("="*80)


def main():
    parser = argparse.ArgumentParser(description="Тестирование производительности PostgreSQL vs Neo4j")
    parser.add_argument("setup_config", nargs="?", default="unknown", help="Конфигурация окружения")
    parser.add_argument("dataset", nargs="?", default="unknown", help="Название датасета")
    parser.add_argument("--seed", type=int, default=None, help="Seed для случайных чисел")
    parser.add_argument("--config", type=str, required=True, help="Путь к JSON конфигурации тестов")
    parser.add_argument("--output", type=str, help="Путь для сохранения результатов")
    parser.add_argument(
        "--count-only", action="store_true", default=False,
        help="Режим только подсчёта: замеряем время вычисления без передачи строк клиенту"
    )
    parser.add_argument(
        "--measure-compute", action="store_true", default=False,
        help="Дополнительно выполнить profiling/count-wrapper замеры compute_avg. По умолчанию выключено."
    )
    args = parser.parse_args()
    run_seed = args.seed if args.seed is not None else random.SystemRandom().randrange(1, 2**32)

    log.info("🎯 Benchmark: PostgreSQL vs Neo4j")
    log.info("Датасет: %s", args.dataset)
    log.info("Конфигурация докера: %s", args.setup_config)
    log.info("Конфигурационный файл: %s", args.config)
    log.info("Режим count-only: %s", args.count_only)
    log.info("Дополнительный compute/profiling замер: %s", args.measure_compute)

    random.seed(run_seed)
    log.info(f"Используется seed запуска: {run_seed}")

    # Загружаем конфигурацию тестов
    config = {}
    if args.config and Path(args.config).exists():
        with open(args.config, 'r', encoding='utf-8') as f:
            config = json.load(f)
        log.info("📋 Загружена конфигурация запросов")
    else:
        log.error("❌ Конфигурационный файл не найден: %s", args.config)
        return 1

    runner = BenchmarkRunner(
        dataset=args.dataset,
        config=config,
        docker_config=args.setup_config,
        count_only=args.count_only,
        measure_compute=args.measure_compute,
        seed=run_seed,
    )

    # Собираем метрики баз данных
    runner.collect_database_metrics()
    if not runner.validate_database_metrics():
        return 1

    # Генерируем пары пользователей ОДИН РАЗ через Neo4j
    log.info("\n🎲 Генерация пользовательских пар через Neo4j...")
    if not runner.generate_user_pairs(seed=run_seed):
        log.error("❌ Не удалось сгенерировать пары пользователей через Neo4j")
        # Пробуем через PostgreSQL как fallback
        log.info("Пробуем через PostgreSQL...")
        # Здесь можно добавить fallback на PostgreSQL если нужно
        return 1

    # Запускаем все запросы PostgreSQL
    log.info("\n🚀 Запуск всех запросов PostgreSQL...")
    if not runner.run_postgres_benchmarks():
        log.error("❌ Не удалось запустить запросы PostgreSQL")
        return 1
    
    # Запускаем все запросы Neo4j
    log.info("\n🚀 Запуск всех запросов Neo4j...")
    if not runner.run_neo4j_benchmarks():
        log.error("❌ Не удалось запустить запросы Neo4j")
        return 1
    
    # Расчет и вывод коэффициентов эффективности
    runner.calculate_efficiency()
    
    # Вывод сводного отчета
    runner.print_summary_report()
    
    # Определяем путь для сохранения
    if args.output:
        output_path = args.output
    else:
        results_dir = Path("results")
        results_dir.mkdir(exist_ok=True)
        
        dataset_size = runner.results["metadata"].get("dataset_size", {})
        users_count = dataset_size.get("users_count", 0)
        
        timestamp = int(time.time())
        output_path = results_dir / f"benchmark_neo4j_pairs_{args.setup_config}_{users_count}u_{timestamp}.json"
    
    # Сохраняем результаты
    saved_path = runner.save_results(output_path)
    
    log.info("🏁 Готово! Результаты сохранены в: %s", saved_path)
    log.info("📊 Методология: тестирование с парами пользователей, сгенерированными через Neo4j")
    return 0


if __name__ == "__main__":
    exit(main())
