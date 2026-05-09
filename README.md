# PostgreSQL vs Neo4j Benchmark

Проект сравнивает PostgreSQL и Neo4j на задачах социальной сети: от простых 1-hop запросов до глубоких обходов графа, поиска путей и аналитических агрегаций. Главная цель - не выбрать "лучшую БД вообще", а определить классы задач, где рациональнее использовать реляционную или графовую модель.

## Краткий вывод

PostgreSQL обычно сильнее на реляционной аналитике, агрегациях, 1-2 hop запросах и сценариях, где данные хорошо ложатся в таблицы, индексы и `GROUP BY`.

Neo4j становится полезнее, когда основная работа - обход связей: shortest path, BFS на несколько уровней, достижимость, пересечения окрестностей, поиск графовых паттернов. Особенно это заметно на плотных графах и при росте глубины обхода.

Текущие результаты проекта нужно трактовать как инженерный бенчмарк для конкретной модели социальной сети, генератора данных, индексов, Docker-конфигураций и набора запросов. Это не универсальная оценка всех возможностей PostgreSQL и Neo4j.

## Что измеряется

Проект генерирует синтетический социальный граф по модели Barabasi-Albert: пользователи, города, возраст, дата регистрации и дружеские связи. Один и тот же набор CSV загружается в PostgreSQL и Neo4j, затем выполняются сопоставимые SQL/Cypher запросы.

Категории запросов:

| Категория | Примеры | Что показывает |
|---|---|---|
| Транзакционные 1-2 hop | `simple_friends`, `friends_of_friends`, `mutual_friends`, `friend_recommendations` | Работа с локальным окружением пользователя |
| Аналитические | `cohort_analysis`, `social_cities`, `age_gap_analysis`, `network_growth`, `age_clustering` | Полнотабличные проходы, JOIN, GROUP BY, агрегаты |
| Deep graph | `deep_traversal_3hop`, `triangle_count`, `shortest_path_length`, `jaccard_similarity` | 3+ hop обходы, паттерны и метрики связности |
| Neo4j advantage | `bfs_5hop`, `path_count_3hop`, `ego_density`, `mutual_reachable_3hop` | Задачи, где ожидается выигрыш нативного графового обхода |

## Структура проекта

```text
.
├── scripts/
│   ├── data_generator.py       # генерация и инкрементальное достраивание CSV-датасета
│   ├── dataset_manager.py      # полный пайплайн: Docker, генерация, загрузка, бенчмарк
│   ├── init_database.py        # схемы и индексы PostgreSQL/Neo4j
│   ├── load_data.py            # параллельная загрузка CSV в обе БД
│   ├── benchmark_queries.py    # SQL и Cypher запросы
│   ├── benchmark_runner.py     # замеры, warmup, TTFR, count-only, JSON-результаты
│   ├── analyze_results.py      # агрегированный отчет и графики
│   ├── make_bench_charts.py    # дополнительные графики для анализа
│   ├── inspect_databases.py    # проверка количества данных в БД
│   └── cleanup_databases.py    # очистка PostgreSQL/Neo4j
├── poor.yaml                   # Docker Compose: слабая конфигурация ресурсов
├── medium.yaml                 # Docker Compose: средняя конфигурация ресурсов
├── rich.yaml                   # Docker Compose: богатая конфигурация ресурсов
├── generated/                  # сгенерированные CSV и metadata.json
├── results/                    # JSON-результаты и текстовые отчеты
├── charts/                     # PNG-графики
├── requirements/requirements.txt
└── docs/PROJECT_REVIEW.md      # аудит проекта, слабые места и рекомендации
```

## Требования

- Python 3.10+.
- Docker и Docker Compose.
- Доступные локальные порты:
  - PostgreSQL: `localhost:5434`
  - Neo4j HTTP: `localhost:7474`
  - Neo4j Bolt: `localhost:7687`
- Python-зависимости из `requirements/requirements.txt`.
- Для Neo4j используется APOC, включенный через `NEO4J_PLUGINS`.

## Установка

```bash
python -m venv venv
. venv/bin/activate
pip install -r requirements/requirements.txt
```

На Windows PowerShell:

```powershell
python -m venv venv
.\venv\Scripts\Activate.ps1
pip install -r requirements\requirements.txt
```

В репозитории уже присутствует `venv/`, но воспроизводимее создавать окружение заново.

## Быстрый запуск

Запустить контейнеры в одной из конфигураций:

```bash
docker-compose -f poor.yaml up -d
```

Инициализировать схемы:

```bash
python scripts/init_database.py init
```

Сгенерировать датасет:

```bash
python scripts/data_generator.py 5000 10
```

Загрузить данные:

```bash
python scripts/load_data.py
```

Финализировать индексы и статистику:

```bash
python scripts/init_database.py finalize
```

Запустить бенчмарк напрямую:

```bash
python scripts/benchmark_runner.py poor super-tiny --config generated/benchmark_config_poor_super-tiny_1.json --output results/manual_run.json
```

Обычно конфигурационный JSON для `benchmark_runner.py` создает `dataset_manager.py`, поэтому для полного сценария удобнее использовать менеджер.

## Полный сценарий

```bash
python scripts/dataset_manager.py --start-from super-tiny
```

Что делает менеджер:

1. Очищает старое состояние баз и `generated/`, если не указан `--no-cleanup`.
2. Инициализирует схемы.
3. Генерирует или достраивает датасет.
4. Копирует CSV в контейнеры.
5. Загружает данные в PostgreSQL и Neo4j.
6. Обновляет индексы и статистику.
7. Прогоняет бенчмарки для `poor`, `medium`, `rich`.
8. Сохраняет JSON в `results/varied/<config>/`.

Полезные опции:

```bash
python scripts/dataset_manager.py --dry-run
python scripts/dataset_manager.py --start-from small
python scripts/dataset_manager.py --no-cleanup --start-from medium
python scripts/dataset_manager.py --count-only
python scripts/dataset_manager.py --measure-compute
python scripts/dataset_manager.py --seed 12345
```

По умолчанию запускается шесть запросов для статьи: `shortest_path_length`, `bfs_5hop`, `mutual_reachable_3hop`, `friends_of_friends`, `friend_recommendations`, `cohort_analysis`. Остальные запросы остаются в коде и могут запускаться через ручной JSON-конфиг.

## Анализ результатов

Сгенерировать аналитический отчет и графики:

```bash
python -X utf8 scripts/analyze_results.py
python scripts/make_bench_charts.py
```

Основные артефакты:

- `results/analysis_report.txt` - текстовый отчет.
- `charts/*.png` - графики по запросам, speedup, compute vs transfer, TTFR.
- `results/varied/<config>/results_*.json` - исходные результаты замеров.

## Как читать метрики

- `avg_time` - полное время выполнения запроса с передачей результата клиенту.
- `ttfr_avg` - time to first result. Для Neo4j берется `result_available_after`, для PostgreSQL измеряется от `execute()` до `fetchone()`.
- `tail_after_first_avg` - хвост после первой строки: `avg_time - ttfr_avg`. Это практичная оценка влияния дочитывания результата и клиентского overhead.
- `compute_avg` - дополнительная experimental-метрика, появляется только при запуске с `--measure-compute`. Для PostgreSQL используется `EXPLAIN (ANALYZE, FORMAT JSON)`, для Neo4j - count-wrapper запрос.
- `avg_results_count` - средний размер результата. Он важен: запрос может быть медленным не из-за вычисления, а из-за большого объема возвращаемых строк.

## Когда выбирать PostgreSQL

PostgreSQL выглядит предпочтительнее, если:

- запросы в основном табличные: фильтрация, JOIN, GROUP BY, сортировки, агрегации;
- глубина обхода мала: 1-hop или часть 2-hop сценариев;
- нужна строгая транзакционная модель, SQL-экосистема и универсальная БД;
- важна аналитика по атрибутам пользователей, датам, городам, возрастным группам;
- графовые связи - только часть доменной модели, а не основная форма запроса.

## Когда выбирать Neo4j

Neo4j выглядит предпочтительнее, если:

- основная нагрузка - обход связей на 3+ уровня;
- нужны shortest path, BFS, достижимость, поиск циклов и подграфов;
- граф плотный, а fanout быстро раздувает SQL JOIN/CTE;
- важнее выразительность графовых паттернов, чем универсальность SQL;
- ожидается много запросов, где стартовая точка - конкретный узел и его окрестность.

## Ограничения текущей методологии

Подробный аудит находится в `docs/PROJECT_REVIEW.md`. Ключевые ограничения:

- выбор тестовых пар пользователей выполняется через Neo4j, что может смещать сценарии;
- генератор данных не фиксирует seed для NumPy, поэтому датасеты не полностью воспроизводимы;
- часть SQL и Cypher запросов не строго эквивалентна по семантике и направленности связей;
- результаты зависят от конкретных индексов, Docker-ресурсов и локального окружения;
- `CREATE UNLOGGED TABLE` ускоряет PostgreSQL, но меняет надежностные свойства по сравнению с обычными таблицами;
- в проекте есть жестко зашитые credentials и имена контейнеров.

## Безопасность

Команды очистки удаляют данные в Docker volumes и локальной папке `generated/`. Перед запуском убедитесь, что используете отдельные тестовые контейнеры и не подключены к рабочим базам.

Особенно внимательно относитесь к:

```bash
python scripts/cleanup_databases.py --config medium
python scripts/dataset_manager.py
make clear-results
```

## Текущее состояние проекта

Проект уже содержит сгенерированные данные, результаты, графики, логи и локальное виртуальное окружение. Для научной или публикационной воспроизводимости рекомендуется вынести `venv/`, `generated/`, `results/`, `charts/` и логи из основной версии репозитория либо хранить результаты отдельными релизными артефактами.
