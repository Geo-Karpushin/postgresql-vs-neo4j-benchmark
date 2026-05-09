#!/usr/bin/env python3
"""
Умный менеджер тестирования с инкрементальной генерацией данных.
Поддерживает тестирование с разными конфигурациями ресурсов (poor, medium, rich).
Исправленный порядок: для каждой РАЗМЕРНОСТИ → три КОНФИГУРАЦИИ ДОКЕРА
"""

import subprocess
import sys
import time
import random
import fcntl
from contextlib import contextmanager

# Принудительно UTF-8 на Windows (cp1251 не поддерживает эмодзи)
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")
import json
import logging
import os
import shutil
from pathlib import Path
from typing import List, Optional, Dict, Any, Tuple
from datetime import datetime
import statistics
from cleanup_databases import DockerManager as CleanupDockerManager
from cleanup_databases import PostgresManager, Neo4jManager, DatabaseConfig
from neo4j import GraphDatabase

BASE_DIR = Path(__file__).parent.parent.resolve()  # Корень проекта
DATA_DIR = BASE_DIR / "generated"
SCRIPTS_DIR = BASE_DIR / "scripts"
RESULTS_DIR = BASE_DIR / "results"
RUN_LOCK_FILE = BASE_DIR / ".benchmark.lock"
DOCKER_RETRIES = 3
DOCKER_BACKOFF = 2

ORDERED_SIZES_VARIED = [
    "super-tiny",
    "tiny",
    "very-small",
    "small",
    "medium",
    "large",
    "x-large"
]

DATASETS_CONFIG_VARIED = {
    "super-tiny": {
        "users": 5_000,
        "avg_friends": 10,
        "iterations": 1,
        "query_runs": {
            # Стандартные транзакционные (1-2 hop)
            "simple_friends": 50,
            "friends_of_friends": 100,
            "mutual_friends": 50,
            "friend_recommendations": 30,
            "shortest_path": 10,
            # Аналитические
            "cohort_analysis": 10,
            "social_cities": 10,
            "age_gap_analysis": 10,
            "network_growth": 6,
            "age_clustering": 6,
            # Deep graph (3+ hop, паттерны)
            "deep_traversal_3hop": 10,
            "triangle_count": 10,
            "shortest_path_length": 8,
            "jaccard_similarity": 10,
            # Neo4j-advantage (нативный BFS, плотность эго-сети, двойная достижимость)
            "bfs_5hop": 8,
            "path_count_3hop": 8,
            "ego_density": 8,
            "mutual_reachable_3hop": 8,
        }
    },
    "tiny": {
        "users": 10_000,
        "avg_friends": 25,
        "iterations": 1,
        "query_runs": {
            "simple_friends": 40,
            "friends_of_friends": 80,
            "mutual_friends": 40,
            "friend_recommendations": 25,
            "shortest_path": 8,
            "cohort_analysis": 8,
            "social_cities": 8,
            "age_gap_analysis": 8,
            "network_growth": 6,
            "age_clustering": 6,
            "deep_traversal_3hop": 8,
            "triangle_count": 8,
            "shortest_path_length": 6,
            "jaccard_similarity": 8,
            "bfs_5hop": 6,
            "path_count_3hop": 6,
            "ego_density": 6,
            "mutual_reachable_3hop": 6,
        }
    },
    "very-small": {
        "users": 20_000,
        "avg_friends": 35,
        "iterations": 1,
        "query_runs": {
            "simple_friends": 30,
            "friends_of_friends": 60,
            "mutual_friends": 30,
            "friend_recommendations": 20,
            "shortest_path": 6,
            "cohort_analysis": 6,
            "social_cities": 6,
            "age_gap_analysis": 6,
            "network_growth": 6,
            "age_clustering": 6,
            "deep_traversal_3hop": 6,
            "triangle_count": 6,
            "shortest_path_length": 5,
            "jaccard_similarity": 6,
            "bfs_5hop": 5,
            "path_count_3hop": 5,
            "ego_density": 5,
            "mutual_reachable_3hop": 5,
        }
    },
    "small": {
        "users": 50_000,
        "avg_friends": 50,
        "iterations": 1,
        "query_runs": {
            "simple_friends": 25,
            "friends_of_friends": 50,
            "mutual_friends": 25,
            "friend_recommendations": 15,
            "shortest_path": 6,
            "cohort_analysis": 6,
            "social_cities": 6,
            "age_gap_analysis": 6,
            "network_growth": 6,
            "age_clustering": 6,
            "deep_traversal_3hop": 5,
            "triangle_count": 5,
            "shortest_path_length": 5,
            "jaccard_similarity": 5,
            "bfs_5hop": 5,
            "path_count_3hop": 5,
            "ego_density": 5,
            "mutual_reachable_3hop": 5,
        }
    },
    "medium": {
        "users": 100_000,
        "avg_friends": 75,
        "iterations": 1,
        "query_runs": {
            "simple_friends": 20,
            "friends_of_friends": 40,
            "mutual_friends": 20,
            "friend_recommendations": 12,
            # shortest_path отключён при medium+ (взрывной рост BFS в PG)
            "cohort_analysis": 6,
            "social_cities": 6,
            "age_gap_analysis": 6,
            "network_growth": 6,
            "age_clustering": 6,
            # deep_traversal_3hop при medium выдаёт тысячи узлов — используем count_only
            "deep_traversal_3hop": 5,
            "triangle_count": 5,
            "shortest_path_length": 4,
            "jaccard_similarity": 5,
            # Neo4j-advantage: уменьшаем число итераций — 5-hop BFS в PG дорог
            "bfs_5hop": 4,
            "path_count_3hop": 4,
            "ego_density": 4,
            "mutual_reachable_3hop": 4,
        }
    },
    "large": {
        "users": 250_000,
        "avg_friends": 100,
        "iterations": 1,
        "query_runs": {
            "simple_friends": 7,
            "friends_of_friends": 7,
            "mutual_friends": 7,
            "friend_recommendations": 7,
            "cohort_analysis": 5,
            "social_cities": 5,
            "age_gap_analysis": 5,
            "network_growth": 5,
            "age_clustering": 5,
            # deep graph при large — только count_only режим, иначе взрыв данных
            "deep_traversal_3hop": 4,
            "triangle_count": 4,
            "shortest_path_length": 4,
            "jaccard_similarity": 4,
            # Neo4j-advantage при large: итераций мало, таймаут для PG защищает
            "bfs_5hop": 3,
            "path_count_3hop": 3,
            "ego_density": 3,
            "mutual_reachable_3hop": 3,
        }
    },
    "x-large": {
        "users": 500_000,
        "avg_friends": 150,
        "iterations": 1,
        "query_runs": {
            "simple_friends": 7,
            "friends_of_friends": 7,
            "mutual_friends": 7,
            "friend_recommendations": 7,
            "cohort_analysis": 5,
            "social_cities": 5,
            "age_gap_analysis": 5,
            "network_growth": 5,
            "age_clustering": 5,
            "deep_traversal_3hop": 3,
            "triangle_count": 3,
            "shortest_path_length": 3,
            "jaccard_similarity": 3,
            # Neo4j-advantage при x-large: PG, скорее всего, упрётся в таймаут
            "bfs_5hop": 3,
            "path_count_3hop": 3,
            "ego_density": 3,
            "mutual_reachable_3hop": 3,
        }
    }
}

# Конфигурации инфраструктуры (от бедной к богатой)
CONFIGS = ["poor", "medium", "rich"]


@contextmanager
def acquire_run_lock(owner: str):
    """Не даёт двум benchmark-режимам одновременно перезапускать Docker."""
    RUN_LOCK_FILE.parent.mkdir(parents=True, exist_ok=True)
    lock_file = open(RUN_LOCK_FILE, "w", encoding="utf-8")
    try:
        try:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError(
                f"Другой benchmark-процесс уже держит lock: {RUN_LOCK_FILE}. "
                "Дождитесь завершения текущего запуска."
            ) from exc
        lock_file.write(f"{owner} pid={os.getpid()} started={datetime.now().isoformat()}\n")
        lock_file.flush()
        yield
    finally:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
        lock_file.close()

# Шесть запросов для статьи: 3 класса, где ожидается преимущество Neo4j,
# и 3 класса, где ожидается преимущество PostgreSQL. Остальные запросы остаются
# в benchmark_queries.py и могут запускаться через ручной JSON-конфиг.
ARTICLE_QUERY_NAMES = (
    "shortest_path_length",
    "bfs_5hop",
    "mutual_reachable_3hop",
    "friends_of_friends",
    "friend_recommendations",
    "cohort_analysis",
)

for _size_config in DATASETS_CONFIG_VARIED.values():
    _query_runs = _size_config.get("query_runs", {})
    _size_config["query_runs"] = {
        query_name: _query_runs[query_name]
        for query_name in ARTICLE_QUERY_NAMES
        if query_name in _query_runs
    }

# Настройка логирования
def setup_logging(config_name: str = "all", dataset_config: str = "varied"):
    """Настраивает логирование с учетом конфигурации"""
    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    log_file = f"testing_{dataset_config}_{config_name}_{timestamp}.log"
    
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s: %(message)s",
        handlers=[
            logging.FileHandler(log_file, encoding='utf-8'),
            logging.StreamHandler()
        ]
    )
    return logging.getLogger()


class DockerManager:
    """Управление docker-контейнерами."""
    
    def __init__(self, config_name: str = "medium", log=None):
        self.config_name = config_name
        self.config_file = f"{config_name}.yaml"
        self.project_name = "postgresql-vs-neo4j-benchmark"
        self.log = log or logging.getLogger()

    @property
    def container_names(self) -> Dict[str, str]:
        """Имена контейнеров и volumes.

        Контейнеры задаются явно через container_name: в YAML → database-benchmark-*
        Volumes именуются по Compose-проекту (директории) → postgresql-vs-neo4j-benchmark_*
        """
        return {
            "neo4j": "database-benchmark-neo4j-1",
            "neo4j_volume": f"{self.project_name}_neo4j_data",
            "postgres": "database-benchmark-postgres-1",
            "postgres_volume": f"{self.project_name}_postgres_data",
        }
    
    def run_command(self, cmd: str, check: bool = True) -> None:
        """Выполнить команду с выводом."""
        self.log.info(f"$ {cmd}")
        result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
        if check and result.returncode != 0:
            raise subprocess.CalledProcessError(result.returncode, cmd, result.stdout, result.stderr)
        return result
    
    def start(self) -> None:
        """Запустить docker-compose.

        Сначала делаем 'down' для гарантированно чистого состояния
        (убираем остановленные контейнеры И сеть), затем 'up'.
        """
        self.log.info(f"🚀 Запуск docker-compose: {self.config_file}")

        if not os.path.exists(self.config_file):
            raise FileNotFoundError(f"Конфиг не найден: {self.config_file}")

        # Тихо сносим старое состояние
        self.run_command(f"docker-compose -f {self.config_file} down", check=False)
        self.run_command(f"docker-compose -f {self.config_file} up -d")
    
    def stop(self) -> None:
        """Остановить docker-compose."""
        self.log.info("🛑 Остановка docker-compose...")
        self.run_command(f"docker-compose -f {self.config_file} down", check=False)
    
    def wait_for_containers(self, timeout: int = 600) -> bool:
        """Дождаться полной загрузки контейнеров."""
        self.log.info(f"⏳ Ожидание загрузки контейнеров (таймаут: {timeout} сек)...")
        
        start_time = time.time()
        containers = self.container_names
        postgres_ready = False
        neo4j_ready = False
        
        neo4j_config = {
            "uri": "bolt://localhost:7687",
            "user": "neo4j",
            "password": "password"
        }
        
        while time.time() - start_time < timeout:
            # Проверяем Postgres
            if not postgres_ready:
                try:
                    check_running = subprocess.run(
                        f"docker ps -q -f name={containers['postgres']}",
                        shell=True, capture_output=True, text=True
                    )
                    
                    if check_running.stdout.strip():
                        result = subprocess.run(
                            f"docker exec {containers['postgres']} pg_isready -U postgres",
                            shell=True, capture_output=True, text=True, timeout=3
                        )
                        
                        if result.returncode == 0:
                            postgres_ready = True
                            self.log.info("✅ Postgres готов")
                except:
                    pass
            
            # Проверяем Neo4j
            if not neo4j_ready:
                try:
                    check_running = subprocess.run(
                        f"docker ps -q -f name={containers['neo4j']}",
                        shell=True, capture_output=True, text=True
                    )
                    
                    if check_running.stdout.strip():
                        driver = GraphDatabase.driver(
                            neo4j_config["uri"],
                            auth=(neo4j_config["user"], neo4j_config["password"]),
                            connection_timeout=3
                        )
                        
                        with driver.session() as session:
                            session.run("RETURN 1")
                        
                        driver.close()
                        neo4j_ready = True
                        self.log.info("✅ Neo4j готов")
                except:
                    pass
            
            if postgres_ready and neo4j_ready:
                self.log.info("✅ Все контейнеры готовы")
                return True
            
            time.sleep(0.5)
        
        self.log.error(f"❌ Таймаут ожидания контейнеров")
        self.log.error(f"Postgres: {'Готов' if postgres_ready else 'Не готов'}")
        self.log.error(f"Neo4j: {'Готов' if neo4j_ready else 'Не готов'}")
        return False


class IncrementalTestingManager:
    """Менеджер инкрементального тестирования с догенерацией данных"""
    
    def __init__(
        self,
        dataset_config: str = "varied",
        start_from: str = None,
        dry_run: bool = False,
        cleanup_needed: bool = True,
        seed: Optional[int] = None,
    ):
        """
        Инициализация менеджера тестирования
        
        Args:
            dataset_config: Конфигурация датасета (varied, fixed_50k, fixed_100k)
            start_from: Размер, с которого начать (если None - начинаем с начала)
            dry_run: Режим тестового запуска
        """
        self.dataset_config = dataset_config
        self.start_from = start_from
        self.dry_run = dry_run
        self.cleanup_needed = cleanup_needed
        self.seed = seed
        self.base_path = DATA_DIR
        self.scripts_path = SCRIPTS_DIR
        
        # Выбор конфигурации датасета
        if dataset_config == "varied":
            self.config = DATASETS_CONFIG_VARIED
            self.ordered_sizes = ORDERED_SIZES_VARIED
        else:
            raise ValueError(f"Неизвестная конфигурация датасета: {dataset_config}")
        
        # Определяем, с какого размера начинать
        if start_from and start_from in self.ordered_sizes:
            start_index = self.ordered_sizes.index(start_from)
            self.sizes_to_process = self.ordered_sizes[start_index:]
        else:
            self.sizes_to_process = self.ordered_sizes.copy()
        
        # Результаты тестирования
        self.results = {}
        self.stats = {
            "total_iterations": 0,
            "successful_iterations": 0,
            "failed_iterations": 0,
            "total_time": 0,
            "sizes_completed": []
        }
        
        # Настройка логирования
        self.log = setup_logging("incremental", dataset_config)
        
        # Проверяем существование необходимых скриптов
        self._check_required_scripts()
        
        # Флаги для одноразовых операций
        self.initial_cleanup_done = False
        self.initial_database_setup_done = False
    
    def _check_required_scripts(self):
        """Проверяет существование необходимых скриптов"""
        required_scripts = [
            "data_generator.py",
            "init_database.py",
            "cleanup_databases.py",
            "load_data.py",
            "inspect_databases.py",
            "benchmark_runner.py"
        ]
        
        for script in required_scripts:
            script_path = self.scripts_path / script
            if not script_path.exists():
                self.log.error(f"❌ Не найден необходимый скрипт: {script}")
                raise FileNotFoundError(f"Скрипт {script} не найден в {self.scripts_path}")
        
        self.log.info("✅ Все необходимые скрипты найдены")
    
    def run_cmd(
        self,
        cmd: List[str],
        capture: bool = False,
        check: bool = True,
        extra_env: Optional[Dict[str, str]] = None,
    ) -> subprocess.CompletedProcess:
        """Запуск команд"""
        if self.dry_run:
            self.log.info(f"DRY RUN: {' '.join(cmd)}")
            return subprocess.CompletedProcess(cmd, 0, "", "")
        # Передаём PYTHONIOENCODING=utf-8 всем дочерним процессам, чтобы эмодзи
        # не вызывали UnicodeEncodeError на Windows-консоли с кодировкой cp1251
        child_env = os.environ.copy()
        child_env["PYTHONIOENCODING"] = "utf-8"
        if extra_env:
            child_env.update(extra_env)
        return subprocess.run(cmd, text=True, capture_output=capture, check=check, env=child_env)
    
    def retry_cmd(self, cmd: List[str], retries: int = DOCKER_RETRIES, backoff: int = DOCKER_BACKOFF) -> bool:
        """Повторный запуск команды с backoff"""
        for attempt in range(retries):
            try:
                self.run_cmd(cmd)
                return True
            except subprocess.CalledProcessError as e:
                self.log.warning(f"Попытка {attempt + 1}/{retries} не удалась: {e}")
                if attempt < retries - 1:
                    sleep_time = backoff * (2 ** attempt)
                    self.log.info(f"Ожидание {sleep_time} секунд перед повторной попыткой...")
                    time.sleep(sleep_time)
        return False
    
    def cleanup_databases(self, infrastructure_config: str = "poor") -> bool:
        """Очистка баз данных - выполняется один раз в начале"""
        if self.initial_cleanup_done:
            self.log.info("✅ Очистка БД уже выполнена ранее, пропускаем")
            return True
        
        self.log.info("🧹 Удаление старого графа...")
        if os.path.exists("generated"):
            shutil.rmtree("generated")
            self.log.info(f"Директория generated удалена")
        else:
            self.log.warning(f"Директория generated не существует")

            
        self.log.info("🧹 Очистка баз данных...")
        try:
            self.run_cmd([
                sys.executable, str(self.scripts_path / "cleanup_databases.py"),
                "--config", infrastructure_config
            ])
            self.log.info("✅ Базы данных очищены")
            self.initial_cleanup_done = True
            return True
        except subprocess.CalledProcessError as e:
            self.log.error(f"❌ Ошибка очистки баз данных: {e}")
            return False
    
    def initialize_databases(self) -> bool:
        """Инициализация схем баз данных - выполняется один раз перед первым тестом"""
        if self.initial_database_setup_done:
            self.log.info("✅ Инициализация БД уже выполнена ранее, пропускаем")
            return True
            
        self.log.info(f"🗃️ Инициализация схем баз данных (однократно перед первой загрузкой)...")
        try:
            self.run_cmd([
                sys.executable, str(self.scripts_path / "init_database.py"),
                "init"
            ])
            self.log.info("✅ Схемы баз данных инициализированы")
            self.initial_database_setup_done = True
            return True
        except subprocess.CalledProcessError as e:
            self.log.error(f"❌ Ошибка инициализации: {e}")
            return False
    
    def finalize_databases(self) -> bool:
        """Финализация баз данных - выполняется один раз после первого теста"""
        self.log.info(f"🔧 Финализация баз данных (однократно после первой загрузки)...")
        try:
            self.run_cmd([
                sys.executable, str(self.scripts_path / "init_database.py"),
                "finalize"
            ])
            self.log.info("✅ Базы данных финализированы")
            return True
        except subprocess.CalledProcessError as e:
            self.log.error(f"❌ Ошибка финализации: {e}")
            return False
    
    def generate_dataset(self, size: str, incremental: bool = False) -> bool:
        """
        Генерация или догенерация датасета
        
        Args:
            size: Размер датасета
            incremental: Флаг инкрементальной генерации
        """
        if incremental:
            self.log.info(f"🔄 Догенерация датасета до размера {size}...")
        else:
            self.log.info(f"🎯 Генерация датасета {size} с нуля...")
        
        config = self.config.get(size, {})
        if not config:
            self.log.error(f"❌ Конфигурация для размера {size} не найдена")
            return False
        
        try:
            cmd = [
                sys.executable, str(self.scripts_path / "data_generator.py"),
                str(config.get("users", 50000)),
                str(config.get("avg_friends", 15))
            ]
            if self.seed is not None:
                cmd.extend(["--seed", str(self.seed)])
            
            self.run_cmd(cmd)
            
            if incremental:
                self.log.info(f"✅ Датасет догенерирован до размера {size}")
            else:
                self.log.info(f"✅ Датасет {size} сгенерирован с нуля")
            return True
            
        except subprocess.CalledProcessError as e:
            self.log.error(f"❌ Ошибка генерации датасета: {e}")
            return False
    
    def copy_dataset_to_containers(self, size: str, incremental: bool = False) -> bool:
        """
        Копирование датасета в контейнеры
        
        Args:
            size: Размер датасета
            incremental: Флаг инкрементальной загрузки
        """
        self.log.info(f"📦 Копирование датасета {size} в контейнеры...")

        # Имена из container_name: в YAML-файлах docker-compose
        postgres_container = "database-benchmark-postgres-1"
        neo4j_container = "database-benchmark-neo4j-1"
        
        # Определяем файлы для копирования
        dataset_dir = self.base_path
        
        if incremental:
            # Для инкрементальной загрузки копируем только новые файлы
            users_file = dataset_dir / "new_users.csv"
            friendships_file = dataset_dir / "new_friendships.csv"
            source_desc = "новых"
        else:
            # Для полной загрузки копируем полные файлы
            users_file = dataset_dir / "users.csv"
            friendships_file = dataset_dir / "friendships.csv"
            source_desc = "полных"
        
        # Проверка файлов
        if not users_file.exists() or not friendships_file.exists():
            self.log.error(f"❌ Файлы датасета не найдены в {dataset_dir}")
            return False
        
        # Команды копирования
        commands = [
            (["docker", "cp", str(users_file), f"{postgres_container}:/tmp/users.csv"], 
             f"Копирование {source_desc} пользователей -> Postgres"),
            (["docker", "exec", postgres_container, "chmod", "644", "/tmp/users.csv"],
             "Установка прав users.csv"),
            (["docker", "cp", str(friendships_file), f"{postgres_container}:/tmp/friendships.csv"],
             f"Копирование {source_desc} дружб -> Postgres"),
            (["docker", "exec", postgres_container, "chmod", "644", "/tmp/friendships.csv"],
             "Установка прав friendships.csv"),
            # Neo4j: копируем в /import/generated/ — путь, который использует load_data.py
            # (file:///generated/users.csv → /import/generated/users.csv, т.к. import_dir=/import)
            (["docker", "exec", neo4j_container, "mkdir", "-p", "/import/generated"],
             "Создание папки /import/generated в Neo4j"),
            (["docker", "cp", str(users_file), f"{neo4j_container}:/import/generated/{users_file.name}"],
             f"Копирование {source_desc} пользователей -> Neo4j"),
            (["docker", "cp", str(friendships_file), f"{neo4j_container}:/import/generated/{friendships_file.name}"],
             f"Копирование {source_desc} дружб -> Neo4j")
        ]
        
        for cmd, desc in commands:
            if not self.retry_cmd(cmd):
                self.log.error(f"❌ Ошибка шага: {desc}")
                return False
        
        self.log.info(f"✅ Датасет {size} скопирован в контейнеры")
        return True
    
    def load_data_to_databases(self, size: str, incremental: bool = False) -> bool:
        """
        Загрузка данных в базы данных
        
        Args:
            size: Размер датасета
        """
        self.log.info(f"📥 Загрузка данных {size} в базы данных...")
        
        try:
            cmd = [
                sys.executable, str(self.scripts_path / "load_data.py")
            ]

            if incremental:
                cmd.append("--incremental")

            metrics_file = (
                RESULTS_DIR / self.dataset_config / "load_metrics" / f"load_{size}.json"
            )
            self.run_cmd(cmd, extra_env={"LOAD_METRICS_OUTPUT": str(metrics_file)})
            
            mode = "дозагрузка" if incremental else "загрузка"
            self.log.info(f"✅ {mode} данных {size} завершена")
            return True
            
        except subprocess.CalledProcessError as e:
            self.log.error(f"❌ Ошибка загрузки данных: {e}")
            return False
    
    def inspect_databases(self) -> bool:
        """Проверка данных в базах"""
        self.log.info("🔍 Проверка данных в базах данных...")
        try:
            self.run_cmd([sys.executable, str(self.scripts_path / "inspect_databases.py")])
            self.log.info("✅ Проверка данных завершена")
            return True
        except subprocess.CalledProcessError as e:
            self.log.error(f"❌ Ошибка проверки данных: {e}")
            return False
    
    def run_benchmarks(
        self,
        infrastructure_config: str,
        size: str,
        iteration: int,
        count_only: bool = False,
        measure_compute: bool = False,
    ) -> Optional[Path]:
        """
        Запуск бенчмарков для конкретной конфигурации.

        Args:
            infrastructure_config: Конфигурация инфраструктуры (poor/medium/rich)
            size: Размер датасета
            iteration: Номер итерации
            count_only: Если True — только время вычисления (COUNT(*) wrap),
                        без передачи строк клиенту
            measure_compute: Если True — дополнительно запускает compute/profiling
                             замеры. По умолчанию выключено.
        """
        mode_label = "count-only" if count_only else ("full+compute" if measure_compute else "full")
        self.log.info(
            f"🚀 Запуск бенчмарков [{mode_label}] для {size} "
            f"(итерация {iteration}, конфигурация: {infrastructure_config})..."
        )

        runner = self.scripts_path / "benchmark_runner.py"
        if not runner.exists():
            self.log.error("❌ Скрипт бенчмарков не найден")
            return None

        # Получаем конфигурацию тестов
        size_config = self.config.get(size, {})
        query_runs = size_config.get("query_runs", {})

        # Создаем временный конфиг файл
        config_file = self.base_path / f"benchmark_config_{infrastructure_config}_{size}_{iteration}.json"
        with open(config_file, 'w', encoding='utf-8') as f:
            json.dump(query_runs, f, indent=2)

        # Создаем файл для результатов
        timestamp = int(time.time())
        suffix = "_count_only" if count_only else ""
        result_file = (
            RESULTS_DIR / self.dataset_config / infrastructure_config
            / f"results_{size}_{iteration}_{timestamp}{suffix}.json"
        )
        result_file.parent.mkdir(parents=True, exist_ok=True)

        cmd = [
            sys.executable, str(runner),
            infrastructure_config,
            size,
            "--config", str(config_file),
            "--output", str(result_file),
        ]
        if count_only:
            cmd.append("--count-only")
        if measure_compute:
            cmd.append("--measure-compute")
        if self.seed is not None:
            cmd.extend(["--seed", str(self.seed)])

        try:
            self.run_cmd(cmd)

            # Удаляем временный конфиг
            config_file.unlink(missing_ok=True)

            if result_file.exists():
                self.log.info(f"✅ Бенчмарки [{mode_label}] завершены, результаты в {result_file}")
                return result_file
            else:
                self.log.error("❌ Файл результатов не создан")
                return None

        except subprocess.CalledProcessError as e:
            self.log.error(f"❌ Ошибка выполнения бенчмарков: {e}")
            return None
    
    def restart_containers_for_config(self, infrastructure_config: str, docker_manager: DockerManager = None) -> bool:
        """
        Перезагрузить контейнеры для указанной конфигурации инфраструктуры
        
        Args:
            infrastructure_config: Конфигурация инфраструктуры (poor, medium, rich)
            docker_manager: Существующий менеджер Docker или None
        
        Returns:
            bool: Успешно ли перезагружены контейнеры
        """
        self.log.info(f"🔄 Перезагрузка контейнеров для конфигурации {infrastructure_config}...")
        
        try:
            # Создаем или используем существующий менеджер Docker
            if not docker_manager:
                docker_manager = DockerManager(config_name=infrastructure_config, log=self.log)
            
            # Останавливаем контейнеры
            self.log.info("🛑 Остановка контейнеров...")
            docker_manager.stop()
            
            # Проверяем, что контейнеры остановились
            containers = docker_manager.container_names
            for container_name in [containers["postgres"], containers["neo4j"]]:
                check_cmd = ["docker", "ps", "-q", "-f", f"name={container_name}"]
                result = subprocess.run(check_cmd, capture_output=True, text=True)
                if result.stdout.strip():
                    self.log.warning(f"Контейнер {container_name} все еще работает, принудительная остановка...")
                    subprocess.run(["docker", "stop", container_name], check=False)
                    time.sleep(2)
            
            # Запускаем контейнеры
            self.log.info("🚀 Запуск контейнеров...")
            docker_manager.start()
            
            # Ждем загрузки контейнеров
            self.log.info("⏳ Ожидание загрузки контейнеров...")
            if docker_manager.wait_for_containers(timeout=600):
                self.log.info("✅ Контейнеры успешно перезагружены")
                return True
            else:
                self.log.error("❌ Не удалось дождаться загрузки контейнеров")
                return False
                
        except Exception as e:
            self.log.error(f"❌ Ошибка при перезагрузке контейнеров: {e}")
            return False
    
    def test_config_for_size(
        self,
        size: str,
        infrastructure_config: str,
        count_only: bool = False,
        measure_compute: bool = False,
    ) -> Dict[str, Any]:
        """
        Тестирование для конкретного размера и конфигурации инфраструктуры
        
        Args:
            size: Размер датасета
            infrastructure_config: Конфигурация инфраструктуры (poor, medium, rich)
        
        Returns:
            Dict: Результаты тестирования
        """
        size_config = self.config.get(size, {})
        iterations = size_config.get("iterations", 1)
        
        config_results = {
            "infrastructure_config": infrastructure_config,
            "size": size,
            "dataset_config": self.dataset_config,
            "iterations": [],
            "start_time": time.time()
        }

        # Шаг 1: Перезагружаем контейнеры для новой конфигурации
        docker_manager = DockerManager(config_name=infrastructure_config, log=self.log)
        if not self.restart_containers_for_config(infrastructure_config, docker_manager):
            config_results["error"] = "Не удалось перезагрузить контейнеры"
            return config_results
        
        # Запускаем итерации для этого размера и конфигурации
        for iteration in range(1, iterations + 1):
            self.log.info(f"\n{'─'*50}")
            self.log.info(f"🔄 ИТЕРАЦИЯ {iteration}/{iterations} для {size} ({infrastructure_config})")
            
            iteration_start_time = time.time()
            
            # Шаг 8: Запуск бенчмарков
            result_file = self.run_benchmarks(
                infrastructure_config,
                size,
                iteration,
                count_only=count_only,
                measure_compute=measure_compute,
            )
            
            iteration_duration = time.time() - iteration_start_time
            
            # Сохраняем результаты итерации
            iteration_result = {
                "iteration": iteration,
                "duration": iteration_duration,
                "status": "success" if result_file else "failed",
                "result_file": str(result_file) if result_file else None
            }
            
            config_results["iterations"].append(iteration_result)
            
            if result_file:
                self.log.info(f"✅ Итерация {iteration} завершена за {iteration_duration:.2f} сек")
            else:
                self.log.error(f"❌ Итерация {iteration} завершилась с ошибкой")
                break
        
        config_results["end_time"] = time.time()
        config_results["total_duration"] = config_results["end_time"] - config_results["start_time"]
        config_results["successful_iterations"] = sum(1 for r in config_results["iterations"] if r["status"] == "success")
        
        return config_results
    
    def run_full_testing(self, count_only: bool = False, measure_compute: bool = False):
        """Запуск полного тестирования в правильном порядке"""
        self.log.info(f"\n")
        self.log.info("ЗАПУСК ПОЛНОГО ТЕСТИРОВАНИЯ")
        self.log.info(f"Конфигурация датасета: {self.dataset_config.upper()}")
        self.log.info(f"Порядок: для каждой РАЗМЕРНОСТИ -> три КОНФИГУРАЦИИ ДОКЕРА")
        self.log.info(f"Режим dry-run: {'Да' if self.dry_run else 'Нет'}")
        self.log.info(f"Режим count_only: {'Да' if count_only else 'Нет'}")
        self.log.info(f"Дополнительный compute/profiling замер: {'Да' if measure_compute else 'Нет'}")
        self.log.info(f"Seed: {self.seed}")
        self.log.info(f"\n")
        
        overall_start_time = time.time()
        all_results = {}
        interrupted = False
        
        # Создаем директории для результатов
        for config in CONFIGS:
            config_dir = RESULTS_DIR / self.dataset_config / config
            config_dir.mkdir(parents=True, exist_ok=True)
        
        # Основной цикл: для каждой РАЗМЕРНОСТИ
        for size_idx, size in enumerate(self.sizes_to_process):
            self.log.info(f"\n{'='*80}")
            self.log.info(f"РАЗМЕРНОСТЬ: {size.upper()} ({size_idx + 1}/{len(self.sizes_to_process)})")
            self.log.info(f"{'='*80}")
            
            size_config = self.config.get(size, {})
            self.log.info(f"📊 Конфигурация: {size_config.get('users', 0):,} пользователей, "
                         f"{size_config.get('avg_friends', 0)} средних друзей")
            
            if self.cleanup_needed and size_idx == 0:
                if not self.cleanup_databases(CONFIGS[2]):
                    self.log.error("❌ Не удалось выполнить первоначальную очистку БД")
                    return

                if not self.initial_database_setup_done:
                    if not self.initialize_databases():
                        self.log.error("Не удалось инициализировать базы данных")
                        return

                if not self.generate_dataset(size, incremental=False):
                    self.log.error(f"❌ Не удалось сгенерировать датасет {size} с нуля")
                    return

                if not self.copy_dataset_to_containers(size, incremental=False):
                    self.log.error("❌ Не удалось скопировать данные в контейнеры")
                    return

                if not self.load_data_to_databases(size, incremental=False):
                    self.log.error("❌ Не удалось загрузить данные в базы")
                    return

                if not self.finalize_databases():
                    self.log.error("⚠️ Не удалось финализировать базы данных")
                    return
            else:
                if not self.generate_dataset(size, incremental=True):
                    self.log.error(f"❌ Не удалось догенерировать датасет {size}")
                    return

                if not self.copy_dataset_to_containers(size, incremental=True):
                    self.log.error("❌ Не удалось скопировать данные в контейнеры")
                    return

                if not self.load_data_to_databases(size, incremental=True):
                    self.log.error("❌ Не удалось загрузить данные в базы")
                    return            
            
            if not self.inspect_databases():
                self.log.warning("⚠️ Проверка данных показала проблемы, но продолжаем...")
            
            for config_idx, config in enumerate(CONFIGS):
                self.log.info(f"\n{'─'*60}")
                self.log.info(f"КОНФИГУРАЦИЯ ДОКЕРА: {config.upper()} ({config_idx + 1}/{len(CONFIGS)})")
                self.log.info(f"{'─'*60}")
                        
                try:
                    config_result = self.test_config_for_size(
                        size=size,
                        infrastructure_config=config,
                        count_only=count_only,
                        measure_compute=measure_compute,
                    )
                    size_bucket = all_results.setdefault(size, {
                        "size": size,
                        "dataset_config": self.dataset_config,
                        "users": size_config.get("users", 0),
                        "avg_friends": size_config.get("avg_friends", 0),
                        "infrastructure_results": {},
                    })
                    size_bucket["infrastructure_results"][config] = config_result
                    
                except KeyboardInterrupt:
                    self.log.warning("⚠️ Тестирование прервано пользователем")
                    interrupted = True
                    break
                except Exception as e:
                    self.log.error(f"❌ Ошибка при тестировании {size}/{config}: {e}")
                    import traceback
                    traceback.print_exc()

            if interrupted:
                break
        
        # Общая сводка
        overall_duration = time.time() - overall_start_time
        self.log.info(f"\n{'='*80}")
        if interrupted:
            self.log.info("🏁 ПОЛНОЕ ТЕСТИРОВАНИЕ ПРЕРВАНО")
        else:
            self.log.info("🏁 ПОЛНОЕ ТЕСТИРОВАНИЕ ЗАВЕРШЕНО")
        self.log.info(f"{'='*80}")
        
        self.log.info("📊 ОБЩАЯ СВОДКА:")
        self.log.info(f"⏱️  Общее время выполнения: {overall_duration:.2f} сек ({overall_duration/60:.2f} мин)")
        self.log.info(f"📁 Результаты сохранены в: {RESULTS_DIR / self.dataset_config}")
        
        # Сохраняем общий отчет
        final_report = {
            "metadata": {
                "timestamp": datetime.now().isoformat(),
                "dataset_config": self.dataset_config,
                "start_from": self.start_from,
                "dry_run": self.dry_run,
                "seed": self.seed,
                "count_only": count_only,
                "measure_compute": measure_compute,
                "total_duration": overall_duration,
                "status": "interrupted" if interrupted else "completed",
                "order": "РАЗМЕРНОСТЬ → КОНФИГУРАЦИИ ДОКЕРА"
            },
            "sizes_tested": self.sizes_to_process,
            "configs_tested": CONFIGS,
            "results": all_results,
            "statistics": self._calculate_statistics(all_results)
        }
        
        report_file = RESULTS_DIR / self.dataset_config / f"final_report_{int(time.time())}.json"
        with open(report_file, 'w', encoding='utf-8') as f:
            json.dump(final_report, f, ensure_ascii=False, indent=2)
        
        self.log.info(f"📋 Итоговый отчет сохранен: {report_file}")
        
        # Выводим краткую статистику
        self._print_summary_statistics(all_results)
    
    def _calculate_statistics(self, all_results: Dict[str, Any]) -> Dict[str, Any]:
        """Вычисляет статистику по результатам тестирования"""
        stats = {
            "by_size": {},
            "by_config": {},
            "overall": {
                "total_iterations": 0,
                "successful_iterations": 0,
                "failed_iterations": 0,
                "total_duration": 0
            }
        }
        
        # Статистика по размерам
        for size_name, size_data in all_results.items():
            size_stats = {
                "total_iterations": 0,
                "successful_iterations": 0,
                "failed_iterations": 0,
                "total_duration": size_data.get(
                    "total_duration",
                    sum(
                        cfg.get("total_duration", 0)
                        for cfg in size_data.get("infrastructure_results", {}).values()
                    ),
                ),
                "configs_completed": 0
            }
            
            # Суммируем по конфигурациям
            for config_name, config_data in size_data.get("infrastructure_results", {}).items():
                iterations = config_data.get("iterations", [])
                successful = sum(1 for r in iterations if r.get("status") == "success")
                
                size_stats["total_iterations"] += len(iterations)
                size_stats["successful_iterations"] += successful
                size_stats["failed_iterations"] += (len(iterations) - successful)
                
                if successful > 0:
                    size_stats["configs_completed"] += 1
                
                # Статистика по конфигурациям
                if config_name not in stats["by_config"]:
                    stats["by_config"][config_name] = {
                        "total_iterations": 0,
                        "successful_iterations": 0,
                        "sizes_completed": 0
                    }
                
                stats["by_config"][config_name]["total_iterations"] += len(iterations)
                stats["by_config"][config_name]["successful_iterations"] += successful
                if successful > 0:
                    stats["by_config"][config_name]["sizes_completed"] += 1
            
            stats["by_size"][size_name] = size_stats
            
            # Обновляем общую статистику
            stats["overall"]["total_iterations"] += size_stats["total_iterations"]
            stats["overall"]["successful_iterations"] += size_stats["successful_iterations"]
            stats["overall"]["failed_iterations"] += size_stats["failed_iterations"]
            stats["overall"]["total_duration"] += size_stats["total_duration"]
        
        return stats
    
    def _print_summary_statistics(self, all_results: Dict[str, Any]):
        """Выводит краткую статистику по результатам"""
        self.log.info("\n📈 КРАТКАЯ СТАТИСТИКА:")
        self.log.info("─" * 60)
        
        # Заголовок
        header = f"{'Размерность':<15} | "
        header += "".join(f"{config:<10} | " for config in CONFIGS)
        header += "Время"
        self.log.info(header)
        
        self.log.info("-" * 60)
        
        # Данные по размерностям
        for size_name in self.sizes_to_process:
            if size_name not in all_results:
                continue
                
            size_data = all_results[size_name]
            row = f"{size_name:<15} | "
            
            for config in CONFIGS:
                if config in size_data.get("infrastructure_results", {}):
                    config_data = size_data["infrastructure_results"][config]
                    successful = config_data.get("successful_iterations", 0)
                    total = len(config_data.get("iterations", []))
                    row += f"{successful}/{total:<8} | "
                else:
                    row += f"{'0/0':<8} | "
            
            duration = size_data.get(
                "total_duration",
                sum(
                    cfg.get("total_duration", 0)
                    for cfg in size_data.get("infrastructure_results", {}).values()
                ),
            )
            row += f"{duration:.1f} сек"
            self.log.info(row)
        
        self.log.info("-" * 60)
        
        # Итоги
        total_sizes = len(self.sizes_to_process)
        completed_sizes = sum(1 for s in all_results.values() if len(s.get("infrastructure_results", {})) > 0)
        
        self.log.info(f"Выполнено: {completed_sizes}/{total_sizes} размерностей")
        self.log.info(f"Конфигурации: {len(CONFIGS)} × {total_sizes} = {len(CONFIGS) * total_sizes} тестовых наборов")


def main():
    """Основная функция"""
    if len(sys.argv) >= 2 and sys.argv[1] == "--help":
        print("Использование: python dataset_manager.py [--start-from SIZE] [--dataset-config CONFIG] [--dry-run]")
        print("\nАргументы:")
        print("  --start-from SIZE      Начать тестирование с указанного размера")
        print("  --no-cleanup           Начать тестирование без очистки старого графа")
        print("  --dataset-config CONFIG Конфигурация датасета (varied)")
        print("  --dry-run              Тестовый запуск без выполнения команд")
        print("  --count-only           Запустить альтернативный COUNT(*) workload")
        print("  --measure-compute      Дополнительно выполнить compute/profiling замеры")
        print("  --seed SEED            Seed генерации данных и тестовых пар")
        print("\nПОРЯДОК ИСПОЛНЕНИЯ:")
        print("  1. Одна очистка БД в самом начале")
        print("  2. Для каждой РАЗМЕРНОСТИ:")
        print("     2.1. Для каждой КОНФИГУРАЦИИ ДОКЕРА (poor, medium, rich):")
        print("          - Перезагрузка контейнеров")
        print("          - Генерация/догенерация данных")
        print("          - Загрузка данных в БД")
        print("          - Запуск бенчмарков")
        print("\nПримеры:")
        print("  python dataset_manager.py")
        print("  python dataset_manager.py --start-from small")
        print("  python dataset_manager.py --dry-run")
        return
    
    # Парсинг аргументов
    start_from = None
    dataset_config = "varied"
    dry_run = False
    cleanup_needed = True
    count_only = False
    measure_compute = False
    seed = random.SystemRandom().randrange(1, 2**32)

    i = 1
    while i < len(sys.argv):
        if sys.argv[i] == "--start-from" and i + 1 < len(sys.argv):
            start_from = sys.argv[i + 1]
            i += 2
        elif sys.argv[i] == "--dataset-config" and i + 1 < len(sys.argv):
            dataset_config = sys.argv[i + 1]
            i += 2
        elif sys.argv[i] == "--dry-run":
            dry_run = True
            i += 1
        elif sys.argv[i] == "--no-cleanup":
            cleanup_needed = False
            i += 1
        elif sys.argv[i] == "--count-only":
            count_only = True
            i += 1
        elif sys.argv[i] == "--measure-compute":
            measure_compute = True
            i += 1
        elif sys.argv[i] == "--seed" and i + 1 < len(sys.argv):
            seed = int(sys.argv[i + 1])
            i += 2
        else:
            print(f"Unknown argument: {sys.argv[i]}")
            return

    try:
        with acquire_run_lock("dataset_manager"):
            # Создаем менеджер тестирования
            manager = IncrementalTestingManager(
                dataset_config=dataset_config,
                start_from=start_from,
                dry_run=dry_run,
                cleanup_needed=cleanup_needed,
                seed=seed,
            )

            # Запускаем полное тестирование
            manager.run_full_testing(count_only=count_only, measure_compute=measure_compute)
        
    except Exception as e:
        print(f"❌ Критическая ошибка: {e}")
        import traceback
        traceback.print_exc()
        return 1
    
    return 0


if __name__ == "__main__":
    exit(main())
