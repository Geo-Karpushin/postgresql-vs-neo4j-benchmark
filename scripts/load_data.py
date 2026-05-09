import os
import sys
import json
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")
import traceback
import psycopg2
from psycopg2.extensions import ISOLATION_LEVEL_AUTOCOMMIT
from neo4j import GraphDatabase
import logging
import time
import threading
import queue

# Настройка логирования
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    datefmt='%H:%M:%S'
)
logger = logging.getLogger(__name__)


def count_csv_records(path):
    with open(path, "r", encoding="utf-8") as f:
        return max(0, sum(1 for _ in f) - 1)

# ---------------- Configuration ----------------

POSTGRES = {
    "host": "localhost",
    "port": 5434,
    "database": "benchmark",
    "user": "postgres",
    "password": "password",
    "connect_timeout": 10
}

NEO4J = {
    "uri": "bolt://localhost:7687",
    "auth": ("neo4j", "password"),
    "max_connection_pool_size": 50,
    "connection_timeout": 30
}

# ------------------------------------------------


def fail(msg):
    logger.error(f"❌ {msg}")
    sys.exit(1)


def info(msg):
    logger.info(f"{msg}")


# =========================================================
#                    PostgreSQL LOADER (для параллельного выполнения)
# =========================================================

def load_postgres_full_parallel(csv_dir, result_queue):
    """Полная загрузка данных в PostgreSQL через COPY (параллельная версия)"""
    users_path = os.path.join(csv_dir, "users.csv")
    friends_path = os.path.join(csv_dir, "friendships.csv")

    info("🐘 [PostgreSQL] Начало полной загрузки...")

    try:
        conn = psycopg2.connect(**POSTGRES)
        conn.autocommit = True
        cur = conn.cursor()

        # 1. Очистка таблиц
        # info("  • Очистка таблиц...")
        # cur.execute("TRUNCATE TABLE friendships CASCADE")
        # cur.execute("TRUNCATE TABLE users CASCADE")
        
        # 2. Загрузка пользователей
        info("  • [PostgreSQL] COPY users.csv...")
        start_time = time.time()
        
        with open(users_path, "r", encoding="utf-8") as f:
            cur.copy_expert("""
                COPY users (user_id, name, age, city, registration_date)
                FROM STDIN WITH (FORMAT CSV, HEADER TRUE, DELIMITER ',')
            """, f)
        
        users_count = cur.rowcount
        users_elapsed = time.time() - start_time
        info(f"    ✓ [PostgreSQL] Пользователей загружено: {users_count:,} ({users_elapsed:.2f} сек)")

        # 3. Загрузка дружбы
        info("  • [PostgreSQL] COPY friendships.csv...")
        start_time = time.time()
        
        with open(friends_path, "r", encoding="utf-8") as f:
            cur.copy_expert("""
                COPY friendships (user_id, friend_id, since)
                FROM STDIN WITH (FORMAT CSV, HEADER TRUE, DELIMITER ',')
            """, f)
        
        friends_count = cur.rowcount
        friends_elapsed = time.time() - start_time
        info(f"    ✓ [PostgreSQL] Связей загружено: {friends_count:,} ({friends_elapsed:.2f} сек)")

        cur.close()
        conn.close()
        
        info(f"✅ [PostgreSQL] Завершено: {users_count:,} пользователей, {friends_count:,} связей")
        result_queue.put(("postgres", True, users_count, friends_count, {
            "users_operations": users_count,
            "relationships_operations": friends_count,
            "users_seconds": users_elapsed,
            "relationships_seconds": friends_elapsed,
        }))
        return True

    except Exception as e:
        info(f"❌ [PostgreSQL] Ошибка COPY: {e}")
        traceback.print_exc()
        result_queue.put(("postgres", False, 0, 0, {}))
        return False

def load_postgres_incremental_parallel(csv_dir, result_queue):
    """Инкрементальная загрузка данных в PostgreSQL (параллельная версия)"""
    users_path = os.path.join(csv_dir, "new_users.csv")
    friends_path = os.path.join(csv_dir, "new_friendships.csv")

    info("🔄 [PostgreSQL] Начало инкрементальной загрузки...")

    try:
        conn = psycopg2.connect(**POSTGRES)
        conn.autocommit = False
        cur = conn.cursor()

        # 1. Загрузка пользователей с обработкой конфликтов
        info("  • [PostgreSQL] Загрузка новых пользователей...")
        start_time = time.time()
        
        cur.execute("""
            CREATE TEMP TABLE temp_users (
                user_id INTEGER PRIMARY KEY,
                name TEXT,
                age INTEGER,
                city TEXT,
                registration_date DATE
            ) ON COMMIT DROP
        """)
        
        with open(users_path, "r", encoding="utf-8") as f:
            cur.copy_expert("""
                COPY temp_users (user_id, name, age, city, registration_date)
                FROM STDIN WITH (FORMAT CSV, HEADER TRUE, DELIMITER ',')
            """, f)
        
        cur.execute("""
            INSERT INTO users (user_id, name, age, city, registration_date)
            SELECT tu.user_id, tu.name, tu.age, tu.city, tu.registration_date
            FROM temp_users tu
            WHERE NOT EXISTS (
                SELECT 1 FROM users u WHERE u.user_id = tu.user_id
            )
        """)
        
        users_added = cur.rowcount
        users_elapsed = time.time() - start_time
        
        cur.execute("SELECT COUNT(*) FROM users")
        total_users = cur.fetchone()[0]
        
        info(f"    ✓ [PostgreSQL] Добавлено пользователей: {users_added:,}, всего: {total_users:,} ({users_elapsed:.2f} сек)")

        # 2. Загрузка дружбы с обработкой конфликтов
        info("  • [PostgreSQL] Загрузка новых связей...")
        start_time = time.time()
        
        cur.execute("""
            CREATE TEMP TABLE temp_friendships (
                user_id INTEGER,
                friend_id INTEGER,
                since DATE
            ) ON COMMIT DROP
        """)
        
        with open(friends_path, "r", encoding="utf-8") as f:
            cur.copy_expert("""
                COPY temp_friendships (user_id, friend_id, since)
                FROM STDIN WITH (FORMAT CSV, HEADER TRUE, DELIMITER ',')
            """, f)
        
        cur.execute("""
            INSERT INTO friendships (user_id, friend_id, since)
            SELECT tf.user_id, tf.friend_id, tf.since
            FROM temp_friendships tf
            WHERE NOT EXISTS (
                SELECT 1 FROM friendships f 
                WHERE f.user_id = tf.user_id AND f.friend_id = tf.friend_id
            )
        """)
        
        friends_added = cur.rowcount
        friends_elapsed = time.time() - start_time
        
        cur.execute("SELECT COUNT(*) FROM friendships")
        total_friends = cur.fetchone()[0]
        
        info(f"    ✓ [PostgreSQL] Добавлено связей: {friends_added:,}, всего: {total_friends:,} ({friends_elapsed:.2f} сек)")

        conn.commit()
        cur.close()
        conn.close()
        
        info(f"✅ [PostgreSQL] Инкрементальная загрузка завершена")
        result_queue.put(("postgres", True, users_added, friends_added, {
            "users_operations": users_added,
            "relationships_operations": friends_added,
            "users_seconds": users_elapsed,
            "relationships_seconds": friends_elapsed,
        }))
        return True

    except Exception as e:
        info(f"❌ [PostgreSQL] Ошибка инкрементальной загрузки: {e}")
        traceback.print_exc()
        if 'conn' in locals():
            conn.rollback()
            conn.close()
        result_queue.put(("postgres", False, 0, 0, {}))
        return False


# =========================================================
#                    Neo4j LOADER (для параллельного выполнения)
# =========================================================

def load_neo4j_full_parallel(csv_dir, result_queue, batch_size=10000):
    """Полная загрузка с созданием НАПРАВЛЕННЫХ связей (параллельная версия)"""
    
    users_csv = f"file:///{csv_dir}/users.csv"
    friends_csv = f"file:///{csv_dir}/friendships.csv"
    
    try:
        driver = GraphDatabase.driver(NEO4J["uri"], auth=NEO4J["auth"])
        
        with driver.session() as session:
            # 1. Загрузка пользователей
            info("  • [Neo4j] Загрузка пользователей...")
            start_time = time.time()
            
            q_users = f"""
                CALL apoc.periodic.iterate(
                    "LOAD CSV WITH HEADERS FROM '{users_csv}' AS row RETURN row",
                    "
                        CREATE (:User {{
                            user_id: toInteger(row.user_id),
                            name: row.name,
                            age: CASE WHEN row.age = '' THEN NULL ELSE toInteger(row.age) END,
                            city: row.city,
                            registration_date: CASE WHEN row.registration_date = '' THEN NULL ELSE date(row.registration_date) END
                        }})
                    ",
                    {{batchSize:{batch_size}, parallel:true, concurrency:4}}
                );
            """

            result = session.run(q_users)
            summary = result.consume()
            
            users_count = session.run("MATCH (u:User) RETURN count(u) AS c").single()["c"]
            users_elapsed = time.time() - start_time
            info(f"    ✓ [Neo4j] Пользователей загружено: {users_count:,} ({users_elapsed:.2f} сек)")
            
            # 2. Создаем индекс для ускорения поиска пользователей при создании связей
            info("  • [Neo4j] Создание индекса для user_id...")
            session.run("CREATE INDEX user_id_index FOR (u:User) ON (u.user_id)")
            session.run("CALL db.awaitIndex('user_id_index')")
            
            # 3. Загрузка НАПРАВЛЕННЫХ связей
            info("  • [Neo4j] Загрузка направленных связей...")
            start_time = time.time()

            q_rels = f"""
                CALL apoc.periodic.iterate(
                    "LOAD CSV WITH HEADERS FROM '{friends_csv}' AS row 
                     RETURN toInteger(row.user_id) as uid, 
                            toInteger(row.friend_id) as fid,
                            CASE WHEN row.since = '' THEN NULL ELSE date(row.since) END as since_date",
                    "MATCH (u:User {{user_id: uid}})
                     MATCH (v:User {{user_id: fid}})
                     CREATE (u)-[:FRIENDS_WITH {{since: since_date}}]->(v)",
                    {{batchSize:{batch_size}, parallel:true}}
                )
            """

            session.run(q_rels)

            rels_count = session.run("MATCH ()-[r:FRIENDS_WITH]->() RETURN count(r) AS c").single()["c"]
            
            rels_elapsed = time.time() - start_time
            info(f"    ✓ [Neo4j] Связей загружено: {rels_count:,} ({rels_elapsed:.2f} сек)")
        
        driver.close()
        info("✅ [Neo4j] Полная загрузка завершена успешно")
        result_queue.put(("neo4j", True, users_count, rels_count, {
            "users_operations": users_count,
            "relationships_operations": rels_count,
            "users_seconds": users_elapsed,
            "relationships_seconds": rels_elapsed,
        }))
        return True

    except Exception as e:
        traceback.print_exc()
        info(f"❌ [Neo4j] Ошибка загрузки: {e}")
        result_queue.put(("neo4j", False, 0, 0, {}))
        return False

def load_neo4j_incremental_parallel(csv_dir, result_queue, batch_size=10000):
    """Инкрементальная загрузка в Neo4j - НАПРАВЛЕННЫЕ связи (параллельная версия)"""
    
    users_csv = f"file:///{csv_dir}/new_users.csv"
    friends_csv = f"file:///{csv_dir}/new_friendships.csv"
    
    try:
        driver = GraphDatabase.driver(NEO4J["uri"], auth=NEO4J["auth"])
        
        with driver.session() as session:
            # 1. Загрузка пользователей
            info("  • [Neo4j] Загрузка новых пользователей...")
            start_time = time.time()
            
            q_users = f"""
                CALL apoc.periodic.iterate(
                    "LOAD CSV WITH HEADERS FROM '{users_csv}' AS row RETURN row",
                    "
                        MERGE (u:User {{user_id: toInteger(row.user_id)}})
                        ON CREATE SET
                            u.name = row.name,
                            u.age = CASE WHEN row.age = '' THEN NULL ELSE toInteger(row.age) END,
                            u.city = row.city,
                            u.registration_date = CASE WHEN row.registration_date = '' THEN NULL ELSE date(row.registration_date) END
                    ",
                    {{batchSize:{batch_size}, parallel:true}}
                );
            """

            session.run(q_users)
            
            result = session.run("MATCH (u:User) RETURN count(u) AS total")
            total_users = result.single()["total"]
            
            users_elapsed = time.time() - start_time
            info(f"    ✓ [Neo4j] Всего пользователей: {total_users:,} ({users_elapsed:.2f} сек)")
            
            # 2. Загрузка НАПРАВЛЕННЫХ связей
            info("  • [Neo4j] Загрузка новых связей...")
            start_time = time.time()

            q_rels = f"""
                CALL apoc.periodic.iterate(
                    "LOAD CSV WITH HEADERS FROM '{friends_csv}' AS row RETURN row",
                    "
                        MATCH (u:User {{user_id: toInteger(row.user_id)}})
                        MATCH (v:User {{user_id: toInteger(row.friend_id)}})
                        CREATE (u)-[:FRIENDS_WITH {{
                            since: CASE WHEN row.since = '' THEN null ELSE date(row.since) END
                        }}]->(v)
                    ",
                    {{batchSize:{batch_size}, parallel:true}}
                );
            """

            session.run(q_rels)

            rels_count = session.run("MATCH ()-[r:FRIENDS_WITH]->() RETURN count(r) AS c").single()["c"]
            
            rels_elapsed = time.time() - start_time
            info(f"    ✓ [Neo4j] Всего связей: {rels_count:,} ({rels_elapsed:.2f} сек)")
        
        driver.close()
        info("✅ [Neo4j] Инкрементальная загрузка завершена успешно")
        result_queue.put(("neo4j", True, total_users, rels_count, {
            "users_operations": count_csv_records(os.path.join(csv_dir, "new_users.csv")),
            "relationships_operations": count_csv_records(os.path.join(csv_dir, "new_friendships.csv")),
            "users_seconds": users_elapsed,
            "relationships_seconds": rels_elapsed,
        }))
        return True

    except Exception as e:
        traceback.print_exc()
        info(f"❌ [Neo4j] Ошибка инкрементальной загрузки: {e}")
        result_queue.put(("neo4j", False, 0, 0, {}))
        return False


# =========================================================
#              МОДИФИЦИРОВАННЫЕ ФУНКЦИИ ДЛЯ ПАРАЛЛЕЛЬНОЙ ЗАГРУЗКИ
# =========================================================

def run_postgres_loader(csv_dir, incremental, result_queue):
    """Запуск загрузчика PostgreSQL в отдельном потоке"""
    if incremental:
        load_postgres_incremental_parallel(csv_dir, result_queue)
    else:
        load_postgres_full_parallel(csv_dir, result_queue)

def run_neo4j_loader(csv_dir, incremental, result_queue):
    """Запуск загрузчика Neo4j в отдельном потоке"""
    if incremental:
        load_neo4j_incremental_parallel(csv_dir, result_queue)
    else:
        load_neo4j_full_parallel(csv_dir, result_queue)


# =========================================================
#                        MAIN
# =========================================================

def load_dataset_parallel(incremental=False):
    """Основная функция загрузки датасета с параллельным выполнением"""
    csv_dir = f"generated"
    if not os.path.isdir(csv_dir):
        fail(f"Папка датасета не найдена: {csv_dir}")
    
    if incremental:
        info(f"🔄 ПАРАЛЛЕЛЬНАЯ ИНКРЕМЕНТАЛЬНАЯ ЗАГРУЗКА ДАТАСЕТА")
    else:
        info(f"🚀 ПАРАЛЛЕЛЬНАЯ ПОЛНАЯ ЗАГРУЗКА ДАТАСЕТА")
    
    total_start = time.time()
    
    # Очередь для сбора результатов из потоков
    result_queue = queue.Queue()
    
    # Создаем и запускаем потоки
    info("\n🎬 Запуск параллельной загрузки в PostgreSQL и Neo4j...")
    
    postgres_thread = threading.Thread(
        target=run_postgres_loader,
        args=(csv_dir, incremental, result_queue),
        name="PostgreSQL-Loader"
    )
    
    neo4j_thread = threading.Thread(
        target=run_neo4j_loader,
        args=(csv_dir, incremental, result_queue),
        name="Neo4j-Loader"
    )
    
    # Запускаем потоки
    postgres_thread.start()
    neo4j_thread.start()
    
    # Ждем завершения обоих потоков
    postgres_thread.join()
    neo4j_thread.join()
    
    # Собираем результаты
    results = {}
    while not result_queue.empty():
        item = result_queue.get()
        if len(item) == 5:
            db_name, success, count1, count2, metrics = item
        else:
            db_name, success, count1, count2 = item
            metrics = {}
        results[db_name] = {
            "success": success,
            "count1": count1,
            "count2": count2,
            "metrics": metrics,
        }
    
    total_elapsed = time.time() - total_start
    
    # Итоговый отчет
    logger.info("\n" + "="*50)
    logger.info("📊 ИТОГИ ПАРАЛЛЕЛЬНОЙ ЗАГРУЗКИ:")
    logger.info("="*50)
    
    pg_success = results.get("postgres", {}).get("success", False)
    neo4j_success = results.get("neo4j", {}).get("success", False)
    
    status_pg = "✅ УСПЕХ" if pg_success else "❌ ОШИБКА"
    status_neo4j = "✅ УСПЕХ" if neo4j_success else "❌ ОШИБКА"
    
    logger.info(f"   PostgreSQL: {status_pg}")
    logger.info(f"   Neo4j:      {status_neo4j}")
    
    # Выводим статистику по загруженным данным
    if pg_success:
        pg_users = results["postgres"]["count1"]
        pg_friends = results["postgres"]["count2"]
        logger.info(f"   PostgreSQL данных: {pg_users:,} пользователей, {pg_friends:,} связей")
    
    if neo4j_success:
        neo4j_users = results["neo4j"]["count1"]
        neo4j_friends = results["neo4j"]["count2"]
        logger.info(f"   Neo4j данных:      {neo4j_users:,} пользователей, {neo4j_friends:,} связей")
    
    logger.info(f"\n⏱️  Общее время параллельной загрузки: {total_elapsed:.2f} секунд")
    logger.info("="*50)

    metrics_output = os.environ.get("LOAD_METRICS_OUTPUT")
    if metrics_output:
        metrics_payload = {
            "incremental": incremental,
            "total_parallel_seconds": total_elapsed,
            "postgres": results.get("postgres", {}),
            "neo4j": results.get("neo4j", {}),
        }
        os.makedirs(os.path.dirname(metrics_output), exist_ok=True)
        with open(metrics_output, "w", encoding="utf-8") as f:
            json.dump(metrics_payload, f, ensure_ascii=False, indent=2)
        logger.info(f"📝 Метрики загрузки сохранены: {metrics_output}")
    
    if pg_success and neo4j_success:
        if incremental:
            logger.info("\n🔄 ПАРАЛЛЕЛЬНАЯ ИНКРЕМЕНТАЛЬНАЯ ЗАГРУЗКА УСПЕШНО ЗАВЕРШЕНА!")
        else:
            logger.info("\n🎉 ПАРАЛЛЕЛЬНАЯ ПОЛНАЯ ЗАГРУЗКА УСПЕШНО ЗАВЕРШЕНА!")
        return True
    else:
        logger.error("\n⚠️  ПАРАЛЛЕЛЬНАЯ ЗАГРУЗКА ЗАВЕРШЕНА С ОШИБКАМИ")
        logger.error("   Проверьте логи выше для деталей")
        return False


def load_dataset(incremental=False):
    """Алиас для обратной совместимости - использует параллельную версию"""
    return load_dataset_parallel(incremental)


if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(description="Параллельная загрузка данных в базы")
    parser.add_argument("--incremental", action="store_true", 
                       help="Инкрементальная загрузка (только новых данных)")
    
    args = parser.parse_args()
    
    success = load_dataset_parallel(incremental=args.incremental)
    
    sys.exit(0 if success else 1)
