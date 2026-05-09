POSTGRES_QUERIES = {
    "simple_friends": {
        "query": """
            SELECT friend_id FROM friendships WHERE user_id = %s
            UNION ALL
            SELECT user_id FROM friendships WHERE friend_id = %s;
        """,
        "description": "Получение всех прямых друзей пользователя (1-hop, ненаправленный граф)"
    },

    "friends_of_friends": {
        "query": """
            WITH direct_friends AS MATERIALIZED (
                SELECT friend_id AS friend FROM friendships WHERE user_id = %s
                UNION
                SELECT user_id AS friend FROM friendships WHERE friend_id = %s
            )
            SELECT DISTINCT friend_id AS fof
            FROM friendships f
            WHERE EXISTS (
                SELECT 1 FROM direct_friends df WHERE df.friend = f.user_id
            )
            AND friend_id != %s
            AND NOT EXISTS (
                SELECT 1 FROM direct_friends df WHERE df.friend = f.friend_id
            )

            UNION

            SELECT DISTINCT user_id AS fof
            FROM friendships f
            WHERE EXISTS (
                SELECT 1 FROM direct_friends df WHERE df.friend = f.friend_id
            )
            AND user_id != %s
            AND NOT EXISTS (
                SELECT 1 FROM direct_friends df WHERE df.friend = f.user_id
            )
            ORDER BY fof
            LIMIT 100;
        """,
        "description": "Поиск до 100 друзей друзей пользователя (2-hop), исключая прямые связи"
    },

    "mutual_friends": {
        "query": """
            WITH a_friends AS (
                SELECT DISTINCT 
                    CASE WHEN user_id = %s THEN friend_id ELSE user_id END AS friend
                FROM friendships 
                WHERE user_id = %s OR friend_id = %s
            ),
            b_friends AS (
                SELECT DISTINCT 
                    CASE WHEN user_id = %s THEN friend_id ELSE user_id END AS friend
                FROM friendships 
                WHERE user_id = %s OR friend_id = %s
            )
            SELECT a.friend AS mutual
            FROM a_friends a
            INNER JOIN b_friends b ON a.friend = b.friend;
        """,
        "description": "Поиск общих друзей для пары пользователей"
    },

    "friend_recommendations": {
        "query": """
            WITH user_friends AS MATERIALIZED (
                SELECT DISTINCT 
                    CASE WHEN user_id = %s THEN friend_id ELSE user_id END AS friend
                FROM friendships 
                WHERE user_id = %s OR friend_id = %s
            ),
            friend_connections AS (
                SELECT 
                    uf.friend AS user_friend_id,
                    CASE 
                        WHEN f.user_id = uf.friend THEN f.friend_id
                        ELSE f.user_id
                    END AS other_person_id
                FROM user_friends uf
                JOIN friendships f ON f.user_id = uf.friend OR f.friend_id = uf.friend
                WHERE CASE 
                        WHEN f.user_id = uf.friend THEN f.friend_id
                        ELSE f.user_id
                    END != %s
            )
            SELECT 
                other_person_id AS candidate,
                COUNT(DISTINCT user_friend_id) AS common_friends
            FROM friend_connections
            WHERE other_person_id NOT IN (SELECT friend FROM user_friends)
            GROUP BY other_person_id
            ORDER BY common_friends DESC, candidate ASC
            LIMIT 50;
        """,
        "description": "Топ-50 рекомендаций новых друзей на основе числа общих друзей"
    },

    "shortest_path": {
        "query": """
            WITH RECURSIVE bfs AS (
                SELECT 
                    %s::INT AS node,
                    ARRAY[%s::INT] AS path,
                    0 AS depth,
                    FALSE as is_target
                UNION ALL
                SELECT
                    new_node,
                    bfs.path || new_node,
                    bfs.depth + 1,
                    new_node = %s
                FROM bfs
                CROSS JOIN LATERAL (
                    SELECT DISTINCT
                        CASE 
                            WHEN f.user_id = bfs.node THEN f.friend_id
                            ELSE f.user_id
                        END as new_node
                    FROM friendships f
                    WHERE (f.user_id = bfs.node OR f.friend_id = bfs.node)
                        AND NOT (
                            CASE 
                                WHEN f.user_id = bfs.node THEN f.friend_id
                                ELSE f.user_id
                            END = ANY(bfs.path)
                        )
                        AND NOT bfs.is_target
                ) next_nodes
                WHERE bfs.depth < 4
            )
            SELECT path, depth
            FROM bfs
            WHERE is_target = TRUE
            ORDER BY depth
            LIMIT 1;
        """,
        "description": "Поиск кратчайшего пути между двумя пользователями (до глубины 4)"
    }
}

NEO4J_QUERIES = {
    "simple_friends": {
        "query": """
            MATCH (u:User {user_id: $user_id})-[:FRIENDS_WITH]-(friend:User)
            RETURN friend.user_id AS friend_id;
        """,
        "description": "Получение всех прямых друзей пользователя (1-hop, ненаправленный граф)"
    },

    "friends_of_friends": {
        "query": """
            CALL () {
                MATCH (u:User {user_id: $user_id})
                RETURN u
            }
            WITH u
            MATCH (u)-[:FRIENDS_WITH]-(f1)-[:FRIENDS_WITH]-(f2:User)
            WHERE f2 <> u AND NOT (u)-[:FRIENDS_WITH]-(f2)
            RETURN DISTINCT f2.user_id AS fof
            ORDER BY fof
            LIMIT 100;
        """,
        "description": "Поиск до 100 друзей друзей пользователя (2-hop), исключая прямые связи"
    },

    "mutual_friends": {
        "query": """
            MATCH (a:User {user_id: $userA})-[:FRIENDS_WITH]-(friend:User)-[:FRIENDS_WITH]-(b:User {user_id: $userB})
            RETURN friend.user_id AS mutual;
        """,
        "description": "Поиск общих друзей для пары пользователей"
    },

    "friend_recommendations": {
        "query": """
            MATCH (me:User {user_id: $user_id})-[:FRIENDS_WITH]-(friend:User)-[:FRIENDS_WITH]-(candidate:User)
            WHERE candidate <> me AND NOT (me)-[:FRIENDS_WITH]-(candidate)
            WITH candidate, count(DISTINCT friend) AS common_friends
            RETURN candidate.user_id AS candidate, common_friends
            ORDER BY common_friends DESC, candidate ASC
            LIMIT 50;
        """,
        "description": "Топ-50 рекомендаций новых друзей на основе количества общих соседей"
    },

    "shortest_path": {
        "query": """
            MATCH (start:User {user_id: $userA})
            MATCH (end:User {user_id: $userB})
            MATCH path = shortestPath((start)-[:FRIENDS_WITH*..4]-(end))
            RETURN [node IN nodes(path) | node.user_id] AS path, 
                   length(path) AS depth
            LIMIT 1;
        """,
        "description": "Поиск кратчайшего пути между двумя пользователями в графе (глубина до 4)"
    }
}

POSTGRES_ANALYTICAL_QUERIES = {
    "cohort_analysis": {
        "query": """
            SELECT 
                EXTRACT(YEAR FROM u.registration_date) as cohort_year,
                EXTRACT(MONTH FROM f.since) as friendship_month,
                COUNT(DISTINCT u.user_id) as users_count,
                COUNT(*) as friendships_count
            FROM users u
            JOIN friendships f ON u.user_id = f.user_id
            WHERE EXTRACT(YEAR FROM f.since) = EXTRACT(YEAR FROM u.registration_date)
            GROUP BY EXTRACT(YEAR FROM u.registration_date), EXTRACT(MONTH FROM f.since)
            ORDER BY cohort_year, friendship_month
        """,
        "description": "Когортный анализ формирования дружеских связей в первый год"
    },

    "social_cities": {
        "query": """
            SELECT 
                u1.city as city,
                COUNT(*) as connections_count,
                COUNT(DISTINCT u2.city) as unique_cities
            FROM friendships f
            JOIN users u1 ON f.user_id = u1.user_id
            JOIN users u2 ON f.friend_id = u2.user_id
            WHERE u1.city <> u2.city
            GROUP BY u1.city
            ORDER BY connections_count DESC
            LIMIT 5
        """,
        "description": "Определение городов с наибольшим числом межгородских дружеских связей"
    },

    "age_gap_analysis": {
        "query": """
            SELECT 
                age_category,
                COUNT(*) as count
            FROM (
                SELECT 
                    CASE 
                        WHEN ABS(u1.age - u2.age) <= 1 THEN '0-1 год'
                        WHEN ABS(u1.age - u2.age) <= 5 THEN '2-5 лет'
                        WHEN ABS(u1.age - u2.age) <= 10 THEN '6-10 лет'
                        ELSE '>10 лет'
                    END as age_category
                FROM friendships f
                JOIN users u1 ON f.user_id = u1.user_id
                JOIN users u2 ON f.friend_id = u2.user_id
                WHERE u1.age IS NOT NULL AND u2.age IS NOT NULL
            ) t
            GROUP BY age_category
            ORDER BY 
                CASE age_category
                    WHEN '0-1 год' THEN 1
                    WHEN '2-5 лет' THEN 2
                    WHEN '6-10 лет' THEN 3
                    ELSE 4
                END
        """,
        "description": "Распределение дружеских связей по разнице возраста пользователей"
    },

    "network_growth": {
        "query": """
            SELECT 
                EXTRACT(YEAR FROM since) as year,
                EXTRACT(MONTH FROM since) as month,
                COUNT(*) as new_friendships
            FROM friendships
            WHERE since >= CURRENT_DATE - INTERVAL '2 years'
            GROUP BY EXTRACT(YEAR FROM since), EXTRACT(MONTH FROM since)
            ORDER BY year, month
            LIMIT 12
        """,
        "description": "Анализ динамики роста социальной сети по месяцам за 2 года"
    },

    "age_clustering": {
        "query": """
            WITH user_stats AS (
                SELECT 
                    u.user_id,
                    u.age,
                    COUNT(DISTINCT CASE WHEN f.user_id = u.user_id THEN f.friend_id END) as degree
                FROM users u
                LEFT JOIN friendships f ON u.user_id = f.user_id
                WHERE u.age IS NOT NULL
                GROUP BY u.user_id, u.age
            )
            SELECT 
                FLOOR(us.age / 10) * 10 as age_group,
                COUNT(DISTINCT us.user_id) as users_count,
                AVG(CASE WHEN us.degree >= 2 THEN 
                    1.0 * (us.degree - 1) / us.degree 
                    ELSE 0 END) as clustering_estimate
            FROM user_stats us
            GROUP BY FLOOR(us.age / 10) * 10
            HAVING COUNT(DISTINCT us.user_id) >= 2
            ORDER BY age_group
        """,
        "description": "Оценка коэффициента кластеризации пользователей по возрастным группам"
    }
}

NEO4J_ANALYTICAL_QUERIES = {
    "cohort_analysis": {
        "query": """
            MATCH (u:User)-[r:FRIENDS_WITH]->(:User)
            WHERE date(r.since).year = date(u.registration_date).year
            RETURN 
                date(u.registration_date).year AS cohort_year,
                date(r.since).month AS friendship_month,
                count(DISTINCT u) AS users_count,
                count(r) AS friendships_count
            ORDER BY cohort_year, friendship_month
        """,
        "description": "Когортный анализ формирования дружеских связей в первый год"
    },

    "social_cities": {
        "query": """
            MATCH (u1:User)-[:FRIENDS_WITH]-(u2:User)
            WHERE u1.city <> u2.city
            RETURN 
                u1.city AS city,
                count(*) AS connections_count,
                count(DISTINCT u2.city) AS unique_cities
            ORDER BY connections_count DESC
            LIMIT 5
        """,
        "description": "Поиск городов с наибольшей межгородской социальной активностью"
    },

    "age_gap_analysis": {
        "query": """
            MATCH (u1:User)
            USING INDEX u1:User(age)
            WHERE u1.age IS NOT NULL
            WITH u1
            MATCH (u1)-[:FRIENDS_WITH]-(u2:User)
            WHERE u2.age IS NOT NULL
            AND elementId(u1) < elementId(u2)
            WITH 
                CASE
                    WHEN abs(u1.age - u2.age) <= 1 THEN '0-1 год'
                    WHEN abs(u1.age - u2.age) <= 5 THEN '2-5 лет'
                    WHEN abs(u1.age - u2.age) <= 10 THEN '6-10 лет'
                    ELSE '>10 лет'
                END AS age_category
            RETURN age_category, count(*) * 2 AS count
            ORDER BY
                CASE age_category
                    WHEN '0-1 год' THEN 1
                    WHEN '2-5 лет' THEN 2
                    WHEN '6-10 лет' THEN 3
                    ELSE 4
                END;
        """,
        "description": "Распределение дружеских связей по возрастной разнице пользователей"
    },

    "network_growth": {
        "query": """
            WITH date() - duration('P2Y') as two_years_ago
            MATCH ()-[r:FRIENDS_WITH]-()
            WHERE r.since IS NOT NULL
            AND r.since >= two_years_ago
            RETURN
                r.since.year AS year,
                r.since.month AS month,
                count(r) AS new_friendships
            ORDER BY year, month
            LIMIT 24;
        """,
        "description": "Динамика роста количества дружеских связей по месяцам за 2 года"
    },

    "age_clustering": {
        "query": """
            MATCH (u:User)
            WHERE u.age IS NOT NULL
            WITH u, count { (u)-[:FRIENDS_WITH]-() } AS degree
            WHERE degree >= 2
            WITH 
                u, 
                degree,
                toInteger(floor(u.age / 10)) * 10 AS age_group
            RETURN 
                age_group,
                count(u) AS users_count,
                avg(1.0 * (degree - 1) / degree) AS clustering_estimate
            ORDER BY age_group;
        """,
        "description": "Коэффициент кластеризации пользователей по возрастным группам"
    }
}

# ─────────────────────────────────────────────────────────────────────────────
# DEEP GRAPH QUERIES — задачи, выгодные для графовых СУБД (Neo4j)
# Тестируют: многоуровневый обход (3+ hop), поиск паттернов (треугольники),
# подсчёт достижимых вершин — задачи, где реляционный подход экспоненциально дороже
# ─────────────────────────────────────────────────────────────────────────────

POSTGRES_DEEP_QUERIES = {
    # 3-hop обход: найти всех достижимых пользователей на расстоянии ≤3
    # PostgreSQL: рекурсивный CTE с ограничением глубины
    "deep_traversal_3hop": {
        "query": """
            WITH RECURSIVE reach AS (
                SELECT
                    CASE WHEN user_id = %s THEN friend_id ELSE user_id END AS neighbor,
                    1 AS depth
                FROM friendships
                WHERE user_id = %s OR friend_id = %s

                UNION

                SELECT
                    CASE WHEN f.user_id = r.neighbor THEN f.friend_id ELSE f.user_id END,
                    r.depth + 1
                FROM reach r
                JOIN friendships f ON (f.user_id = r.neighbor OR f.friend_id = r.neighbor)
                WHERE r.depth < 3
            )
            SELECT COUNT(DISTINCT neighbor) AS reachable_count
            FROM reach
            WHERE neighbor != %s
        """,
        "description": "Подсчёт уникальных пользователей, достижимых за ≤3 шага (deep BFS)"
    },

    # Подсчёт треугольников: сколько пар друзей пользователя также дружат между собой
    # PostgreSQL: self-join пар друзей с проверкой рёбер
    "triangle_count": {
        "query": """
            WITH user_friends AS (
                SELECT CASE WHEN user_id = %s THEN friend_id ELSE user_id END AS friend
                FROM friendships
                WHERE user_id = %s OR friend_id = %s
            )
            SELECT COUNT(*) AS triangles
            FROM user_friends a
            JOIN user_friends b ON a.friend < b.friend
            WHERE EXISTS (
                SELECT 1 FROM friendships f
                WHERE (f.user_id = a.friend AND f.friend_id = b.friend)
                   OR (f.user_id = b.friend AND f.friend_id = a.friend)
            )
        """,
        "description": "Подсчёт замкнутых треугольников (друзья, дружащие между собой)"
    },

    # Длина кратчайшего пути (только длина, без пути)
    # Оптимизация shortest_path: двусторонний ограниченный BFS.
    # Старый вариант хранил ARRAY visited и фактически перечислял простые пути,
    # что взрывалось на плотных графах и давало таймауты уже на very-small.
    "shortest_path_length": {
        "query": """
            WITH RECURSIVE
            a_reach(node, depth) AS (
                SELECT
                    %s::INT AS node,
                    0 AS depth
                UNION
                SELECT
                    CASE WHEN f.user_id = a.node THEN f.friend_id ELSE f.user_id END AS node,
                    a.depth + 1 AS depth
                FROM a_reach a
                JOIN friendships f ON f.user_id = a.node OR f.friend_id = a.node
                WHERE a.depth < 2
            ),
            b_reach(node, depth) AS (
                SELECT
                    %s::INT AS node,
                    0 AS depth
                UNION
                SELECT
                    CASE WHEN f.user_id = b.node THEN f.friend_id ELSE f.user_id END AS node,
                    b.depth + 1 AS depth
                FROM b_reach b
                JOIN friendships f ON f.user_id = b.node OR f.friend_id = b.node
                WHERE b.depth < 3
            )
            SELECT MIN(a.depth + b.depth) AS path_length
            FROM a_reach a
            JOIN b_reach b ON a.node = b.node
            WHERE a.depth + b.depth BETWEEN 1 AND 5
        """,
        "description": "Длина кратчайшего пути (BFS, глубина ≤5) — только метрика, без передачи пути"
    },

    # Общий индекс Жаккара: насколько пересекаются окрестности двух пользователей
    "jaccard_similarity": {
        "query": """
            WITH a_friends AS (
                SELECT CASE WHEN user_id = %s THEN friend_id ELSE user_id END AS friend
                FROM friendships WHERE user_id = %s OR friend_id = %s
            ),
            b_friends AS (
                SELECT CASE WHEN user_id = %s THEN friend_id ELSE user_id END AS friend
                FROM friendships WHERE user_id = %s OR friend_id = %s
            ),
            intersection AS (
                SELECT COUNT(*) AS cnt FROM a_friends a JOIN b_friends b ON a.friend = b.friend
            ),
            union_count AS (
                SELECT COUNT(DISTINCT friend) AS cnt FROM (
                    SELECT friend FROM a_friends UNION ALL SELECT friend FROM b_friends
                ) t
            )
            SELECT
                CASE WHEN u.cnt = 0 THEN 0.0
                     ELSE ROUND(i.cnt::numeric / u.cnt, 4)
                END AS jaccard_index
            FROM intersection i, union_count u
        """,
        "description": "Индекс Жаккара (сходство соседств) для пары пользователей"
    }
}

NEO4J_DEEP_QUERIES = {
    # 3-hop обход: нативный граф — просто переменная длина пути
    "deep_traversal_3hop": {
        "query": """
            MATCH (u:User {user_id: $user_id})-[:FRIENDS_WITH*1..3]-(neighbor:User)
            WHERE neighbor.user_id <> $user_id
            RETURN count(DISTINCT neighbor.user_id) AS reachable_count
        """,
        "description": "Подсчёт уникальных пользователей, достижимых за ≤3 шага (deep BFS)"
    },

    # Треугольники: шаблон (u)-[a]-(v)-[b]-(w)-[c]-(u), в Neo4j это один MATCH
    "triangle_count": {
        "query": """
            MATCH (u:User {user_id: $user_id})-[:FRIENDS_WITH]-(a:User)-[:FRIENDS_WITH]-(b:User)-[:FRIENDS_WITH]-(u)
            RETURN count(DISTINCT [a.user_id, b.user_id]) AS triangles
        """,
        "description": "Подсчёт замкнутых треугольников (друзья, дружащие между собой)"
    },

    # Длина кратчайшего пути через встроенный shortestPath
    "shortest_path_length": {
        "query": """
            MATCH (s:User {user_id: $userA}), (e:User {user_id: $userB})
            MATCH path = shortestPath((s)-[:FRIENDS_WITH*..5]-(e))
            RETURN length(path) AS path_length
            LIMIT 1
        """,
        "description": "Длина кратчайшего пути (встроенный BFS Neo4j) — только метрика"
    },

    # Индекс Жаккара через пересечение множеств соседей
    "jaccard_similarity": {
        "query": """
            MATCH (a:User {user_id: $userA})-[:FRIENDS_WITH]-(common:User)-[:FRIENDS_WITH]-(b:User {user_id: $userB})
            WITH count(DISTINCT common) AS intersection_size
            MATCH (x:User {user_id: $userA})-[:FRIENDS_WITH]-(na:User)
            WITH intersection_size, count(DISTINCT na) AS a_size
            MATCH (y:User {user_id: $userB})-[:FRIENDS_WITH]-(nb:User)
            WITH intersection_size, a_size, count(DISTINCT nb) AS b_size
            RETURN
                CASE WHEN (a_size + b_size - intersection_size) = 0 THEN 0.0
                     ELSE round(toFloat(intersection_size) / (a_size + b_size - intersection_size), 4)
                END AS jaccard_index
        """,
        "description": "Индекс Жаккара (сходство соседств) для пары пользователей"
    }
}

# Словари параметров для новых deep-запросов (чтобы benchmark_runner знал сигнатуру)
DEEP_QUERY_PARAM_COUNTS = {
    "deep_traversal_3hop": {"pg_user_args": 4, "neo_args": ["user_id"]},
    "triangle_count":      {"pg_user_args": 3, "neo_args": ["user_id"]},
    "shortest_path_length": {"pg_user_args": 2, "neo_args": ["userA", "userB"]},
    "jaccard_similarity":   {"pg_user_args": 6, "neo_args": ["userA", "userB"]},
}


# ═════════════════════════════════════════════════════════════════════════════
# NEO4J ADVANTAGE QUERIES
# Задачи, специально спроектированные так, чтобы Neo4j выигрывал за счёт:
#   • нативного BFS с index-free adjacency (не надо JOIN на каждом уровне)
#   • lazy/streaming traversal (первый результат возвращается раньше)
#   • встроенных алгоритмов графа (allShortestPaths, variable-length paths)
#   • отсутствия накладных расходов на материализацию промежуточных таблиц
#
# Для наглядного сравнения каждый запрос измеряется в двух режимах:
#   1. FULL  — полное время (все строки переданы клиенту)
#   2. TTFR  — Time To First Result (первая строка готова)
# ═════════════════════════════════════════════════════════════════════════════

POSTGRES_NEO4J_ADVANTAGE_QUERIES = {

    # ── 1. BFS 5-hop ─────────────────────────────────────────────────────────
    # Подсчёт уникальных пользователей, достижимых в ≤ 5 прыжков.
    # PG: рекурсивный CTE — на каждом уровне JOIN всей таблицы friendships,
    #     промежуточная рабочая таблица растёт на O(fanout^level).
    # Neo4j: нативный BFS с pointer-chasing, O(V+E).
    "bfs_5hop": {
        "query": """
            WITH RECURSIVE reach(neighbor, depth) AS (
                SELECT
                    CASE WHEN user_id = %s THEN friend_id ELSE user_id END,
                    1
                FROM friendships
                WHERE user_id = %s OR friend_id = %s

                UNION

                SELECT
                    CASE WHEN f.user_id = r.neighbor THEN f.friend_id ELSE f.user_id END,
                    r.depth + 1
                FROM reach r
                JOIN friendships f
                  ON (f.user_id = r.neighbor OR f.friend_id = r.neighbor)
                WHERE r.depth < 5
            )
            SELECT COUNT(DISTINCT neighbor) AS reachable_5hop
            FROM reach
            WHERE neighbor != %s
        """,
        "description": "BFS 5-hop: кол-во уникальных пользователей в радиусе 5 прыжков"
    },

    # ── 2. ALL simple paths length=3 ────────────────────────────────────────
    # Подсчёт всех простых путей длиной ровно 3 рёбра между двумя узлами.
    # PG: тройной JOIN (три последовательных hop) — no deduplication,
    #     нужно отсекать циклы вручную условиями ≠.
    # Neo4j: шаблонное сопоставление с *3 даёт все пути одним MATCH.
    # Показывает превосходство Neo4j в перечислении путей.
    "path_count_3hop": {
        "query": """
            WITH
            hop1 AS (
                SELECT
                    CASE WHEN user_id = %s THEN friend_id ELSE user_id END AS n1
                FROM friendships
                WHERE user_id = %s OR friend_id = %s
            ),
            hop2 AS (
                SELECT
                    h1.n1,
                    CASE WHEN f.user_id = h1.n1 THEN f.friend_id ELSE f.user_id END AS n2
                FROM hop1 h1
                JOIN friendships f
                  ON (f.user_id = h1.n1 OR f.friend_id = h1.n1)
                WHERE CASE WHEN f.user_id = h1.n1 THEN f.friend_id ELSE f.user_id END != %s
                  AND CASE WHEN f.user_id = h1.n1 THEN f.friend_id ELSE f.user_id END != h1.n1
            ),
            hop3 AS (
                SELECT
                    h2.n1, h2.n2,
                    CASE WHEN f.user_id = h2.n2 THEN f.friend_id ELSE f.user_id END AS n3
                FROM hop2 h2
                JOIN friendships f
                  ON (f.user_id = h2.n2 OR f.friend_id = h2.n2)
                WHERE CASE WHEN f.user_id = h2.n2 THEN f.friend_id ELSE f.user_id END = %s
                  AND h2.n2 != %s
            )
            SELECT COUNT(*) AS path_count_3hop
            FROM hop3
        """,
        "description": "Подсчёт всех простых путей длиной ровно 3 между двумя пользователями"
    },

    # ── 3. Ego-network density ───────────────────────────────────────────────
    # Плотность непосредственного окружения: (ребра_среди_друзей) / (k*(k-1)/2).
    # PG: self-join множества друзей (O(k²) с проверкой EXISTS/JOIN в friendships).
    # Neo4j: шаблон (u)-(a)-(b)-(u) — тройная traversal с нативным ключом узла.
    # При k > 50 Neo4j выигрывает, потому что index-free adjacency избегает
    # повторных сканов при обходе k² пар.
    "ego_density": {
        "query": """
            WITH friends AS (
                SELECT CASE WHEN user_id = %s THEN friend_id ELSE user_id END AS friend
                FROM friendships
                WHERE user_id = %s OR friend_id = %s
            ),
            counts AS (
                SELECT COUNT(*) AS k FROM friends
            ),
            edges AS (
                SELECT COUNT(*) AS e
                FROM friends a
                JOIN friends b ON a.friend < b.friend
                JOIN friendships f
                  ON (f.user_id = a.friend AND f.friend_id = b.friend)
                  OR (f.user_id = b.friend AND f.friend_id = a.friend)
            )
            SELECT
                CASE WHEN k <= 1 THEN 0.0
                     ELSE ROUND((2.0 * e / (k * (k - 1)::float))::numeric, 4)
                END AS density
            FROM counts, edges
        """,
        "description": "Плотность эго-сети: доля реально связанных пар среди прямых друзей"
    },

    # ── 4. Mutual reachability 3-hop ─────────────────────────────────────────
    # Сколько пользователей достижимы ОБОИМИ участниками пары за ≤ 3 прыжка?
    # PG: два независимых рекурсивных CTE (по одному на каждого пользователя)
    #     с последующим JOIN для пересечения — двойной O(E×depth) overhead.
    # Neo4j: единственный MATCH с двумя концами пути + DISTINCT intersection.
    # При глубине 3+ Neo4j выигрывает из-за глобального graph-aware планировщика.
    "mutual_reachable_3hop": {
        "query": """
            WITH RECURSIVE
            reach_a(node, depth) AS (
                SELECT CASE WHEN user_id = %s THEN friend_id ELSE user_id END, 1
                FROM friendships
                WHERE user_id = %s OR friend_id = %s
                UNION
                SELECT CASE WHEN f.user_id = r.node THEN f.friend_id ELSE f.user_id END, r.depth + 1
                FROM reach_a r
                JOIN friendships f ON (f.user_id = r.node OR f.friend_id = r.node)
                WHERE r.depth < 3
            ),
            reach_b(node, depth) AS (
                SELECT CASE WHEN user_id = %s THEN friend_id ELSE user_id END, 1
                FROM friendships
                WHERE user_id = %s OR friend_id = %s
                UNION
                SELECT CASE WHEN f.user_id = r.node THEN f.friend_id ELSE f.user_id END, r.depth + 1
                FROM reach_b r
                JOIN friendships f ON (f.user_id = r.node OR f.friend_id = r.node)
                WHERE r.depth < 3
            )
            SELECT COUNT(DISTINCT a.node) AS mutual_reachable
            FROM reach_a a
            JOIN reach_b b ON a.node = b.node
            WHERE a.node != %s AND a.node != %s
        """,
        "description": "Кол-во узлов, достижимых ОБОИМИ пользователями за ≤3 прыжка (двойной BFS)"
    }
}

NEO4J_NEO4J_ADVANTAGE_QUERIES = {

    # ── 1. BFS 5-hop ─────────────────────────────────────────────────────────
    # Нативный обход с переменной длиной пути — O(V+E) без временных таблиц.
    "bfs_5hop": {
        "query": """
            MATCH (u:User {user_id: $user_id})-[:FRIENDS_WITH*1..5]-(n:User)
            WHERE n.user_id <> $user_id
            RETURN count(DISTINCT n.user_id) AS reachable_5hop
        """,
        "description": "BFS 5-hop: кол-во уникальных пользователей в радиусе 5 прыжков"
    },

    # ── 2. ALL simple paths length=3 ────────────────────────────────────────
    # MATCH со строго фиксированной длиной *3 — шаблонный поиск без accumulation.
    # Neo4j не материализует промежуточные пути; в PG требуется тройной JOIN.
    "path_count_3hop": {
        "query": """
            MATCH (a:User {user_id: $userA})-[:FRIENDS_WITH*3]-(b:User {user_id: $userB})
            RETURN count(*) AS path_count_3hop
        """,
        "description": "Подсчёт всех простых путей длиной ровно 3 между двумя пользователями"
    },

    # ── 3. Ego-network density ───────────────────────────────────────────────
    # Паттерн-замыкание (u)-(a)-(b)-(u): Neo4j использует adjacency traversal
    # вместо декартова произведения пар.
    "ego_density": {
        "query": """
            MATCH (u:User {user_id: $user_id})-[:FRIENDS_WITH]-(f:User)
            WITH u, count(DISTINCT f) AS k
            WHERE k > 1
            MATCH (u)-[:FRIENDS_WITH]-(a:User)-[:FRIENDS_WITH]-(b:User)-[:FRIENDS_WITH]-(u)
            WHERE elementId(a) < elementId(b)
            WITH k, count(*) AS triangles
            RETURN
                CASE WHEN k <= 1 THEN 0.0
                     ELSE round(2.0 * triangles / (k * toFloat(k - 1)), 4)
                END AS density
        """,
        "description": "Плотность эго-сети: доля реально связанных пар среди прямых друзей"
    },

    # ── 4. Mutual reachability 3-hop ─────────────────────────────────────────
    # Два переменных пути из двух источников сходятся в один MATCH с единственным
    # scan планировщика — нет двойного accumulation как в PG.
    # Используем чистый Cypher без APOC: [x IN a_nodes WHERE x IN b_nodes].
    "mutual_reachable_3hop": {
        "query": """
            MATCH (a:User {user_id: $userA})-[:FRIENDS_WITH*1..3]-(mid:User)
            WHERE mid.user_id <> $userA AND mid.user_id <> $userB
            WITH collect(DISTINCT mid) AS a_nodes
            MATCH (b:User {user_id: $userB})-[:FRIENDS_WITH*1..3]-(mid2:User)
            WHERE mid2.user_id <> $userA AND mid2.user_id <> $userB
            WITH a_nodes, collect(DISTINCT mid2) AS b_nodes
            RETURN size([x IN a_nodes WHERE x IN b_nodes]) AS mutual_reachable
        """,
        "description": "Кол-во узлов, достижимых ОБОИМИ пользователями за ≤3 прыжка"
    }
}

# Параметры Neo4j-advantage запросов
NEO4J_ADVANTAGE_PARAM_COUNTS = {
    "bfs_5hop":              {"pg_user_args": 4, "neo_args": ["user_id"]},
    "path_count_3hop":       {"pg_user_args": 6, "neo_args": ["userA", "userB"]},
    "ego_density":           {"pg_user_args": 3, "neo_args": ["user_id"]},
    "mutual_reachable_3hop": {"pg_user_args": 8, "neo_args": ["userA", "userB"]},
}

# Запросы для научной статьи: шесть сопоставимых задач с ограниченной выдачей
# там, где в production обычно возвращают top-N, а не весь фронт обхода.
ARTICLE_NEO4J_QUERIES = (
    "shortest_path_length",
    "bfs_5hop",
    "mutual_reachable_3hop",
)

ARTICLE_POSTGRES_QUERIES = (
    "friends_of_friends",
    "friend_recommendations",
    "cohort_analysis",
)

ARTICLE_QUERIES = ARTICLE_NEO4J_QUERIES + ARTICLE_POSTGRES_QUERIES
