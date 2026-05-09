#!/usr/bin/env python3
"""
Write throughput benchmark for PostgreSQL and Neo4j.

This is intentionally separate from the read/query benchmark. It measures
logical row writes per second for users, relationships, and the combined
workload on each docker-compose resource profile.
"""

import argparse
import json
import logging
import os
import random
import sys
import time
import fcntl
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Iterable, List, Sequence, Tuple

import psycopg2
from psycopg2.extras import execute_values
from neo4j import GraphDatabase

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

BASE_DIR = Path(__file__).resolve().parent.parent
if str(BASE_DIR / "scripts") not in sys.path:
    sys.path.insert(0, str(BASE_DIR / "scripts"))

from dataset_manager import DockerManager  # noqa: E402


CONFIGS = ("poor", "medium", "rich")
WRITE_SIZE_PROFILES = {
    "varied": (
        {"name": "tiny", "users": 1_000, "relationships": 5_000},
        {"name": "small", "users": 5_000, "relationships": 25_000},
        {"name": "medium", "users": 10_000, "relationships": 50_000},
        {"name": "large", "users": 25_000, "relationships": 125_000},
    ),
}
RESULTS_DIR = BASE_DIR / "results" / "write_throughput"
RUN_LOCK_FILE = BASE_DIR / ".benchmark.lock"

POSTGRES = {
    "host": "localhost",
    "port": 5434,
    "database": "benchmark",
    "user": "postgres",
    "password": "password",
    "connect_timeout": 10,
}

NEO4J = {
    "uri": "bolt://localhost:7687",
    "auth": ("neo4j", "password"),
}

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s: %(message)s")
log = logging.getLogger("write-throughput")


@contextmanager
def acquire_run_lock(owner: str):
    """Prevent concurrent modes from restarting the same Docker project."""
    lock_file = open(RUN_LOCK_FILE, "w", encoding="utf-8")
    try:
        try:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError(
                f"Another benchmark process already holds {RUN_LOCK_FILE}. "
                "Wait for it to finish before running write throughput."
            ) from exc
        lock_file.write(f"{owner} pid={os.getpid()} started={datetime.now(timezone.utc).isoformat()}\n")
        lock_file.flush()
        yield
    finally:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
        lock_file.close()


@dataclass
class ThroughputPhase:
    operations: int
    seconds: float
    ops_per_second: float


@dataclass
class EngineThroughput:
    users: ThroughputPhase
    relationships: ThroughputPhase
    total: ThroughputPhase


def chunked(items: Sequence, size: int) -> Iterable[Sequence]:
    for start in range(0, len(items), size):
        yield items[start:start + size]


def throughput_phase(operations: int, seconds: float) -> ThroughputPhase:
    return ThroughputPhase(
        operations=operations,
        seconds=seconds,
        ops_per_second=(operations / seconds) if seconds > 0 else 0.0,
    )


def make_users(count: int) -> List[Tuple[int, str, int, str, str]]:
    created_at = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
    cities = ("Moscow", "SPb", "Kazan", "Novosibirsk", "Ekaterinburg")
    return [
        (i, f"throughput_user_{i}", 18 + (i % 52), cities[i % len(cities)], created_at)
        for i in range(1, count + 1)
    ]


def make_relationships(user_count: int, relationship_count: int, seed: int) -> List[Tuple[int, int, str]]:
    max_relationships = user_count * (user_count - 1)
    if relationship_count > max_relationships:
        raise ValueError(
            f"relationship_count={relationship_count} exceeds maximum unique directed "
            f"relationships for {user_count} users ({max_relationships})"
        )
    rng = random.Random(seed)
    since = datetime.now(timezone.utc).date().isoformat()
    rels = []
    seen = set()
    while len(rels) < relationship_count:
        a = rng.randint(1, user_count)
        b = rng.randint(1, user_count)
        if a == b:
            continue
        key = (a, b)
        if key in seen:
            continue
        seen.add(key)
        rels.append((a, b, since))
    return rels


def ensure_postgres_schema(conn) -> None:
    with conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS write_throughput_users (
                run_id TEXT NOT NULL,
                user_id BIGINT NOT NULL,
                name TEXT NOT NULL,
                age INTEGER,
                city TEXT,
                created_at TIMESTAMPTZ NOT NULL,
                PRIMARY KEY (run_id, user_id)
            );
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS write_throughput_friendships (
                run_id TEXT NOT NULL,
                user_id BIGINT NOT NULL,
                friend_id BIGINT NOT NULL,
                since DATE NOT NULL,
                PRIMARY KEY (run_id, user_id, friend_id)
            );
        """)
        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_write_throughput_friendships_run
            ON write_throughput_friendships (run_id);
        """)
    conn.commit()


def cleanup_postgres_run(conn, run_id: str) -> None:
    with conn.cursor() as cur:
        cur.execute("DELETE FROM write_throughput_friendships WHERE run_id = %s", (run_id,))
        cur.execute("DELETE FROM write_throughput_users WHERE run_id = %s", (run_id,))
    conn.commit()


def run_postgres_throughput(
    run_id: str,
    users: Sequence[Tuple[int, str, int, str, str]],
    relationships: Sequence[Tuple[int, int, str]],
    batch_size: int,
    keep_data: bool,
) -> EngineThroughput:
    log.info("🐘 PostgreSQL write throughput...")
    conn = psycopg2.connect(**POSTGRES)
    conn.autocommit = False
    try:
        ensure_postgres_schema(conn)
        cleanup_postgres_run(conn, run_id)

        user_start = time.perf_counter()
        with conn.cursor() as cur:
            for batch in chunked(users, batch_size):
                rows = [(run_id, *row) for row in batch]
                execute_values(
                    cur,
                    """
                    INSERT INTO write_throughput_users
                        (run_id, user_id, name, age, city, created_at)
                    VALUES %s
                    """,
                    rows,
                    page_size=batch_size,
                )
                conn.commit()
        user_seconds = time.perf_counter() - user_start

        rel_start = time.perf_counter()
        with conn.cursor() as cur:
            for batch in chunked(relationships, batch_size):
                rows = [(run_id, *row) for row in batch]
                execute_values(
                    cur,
                    """
                    INSERT INTO write_throughput_friendships
                        (run_id, user_id, friend_id, since)
                    VALUES %s
                    """,
                    rows,
                    page_size=batch_size,
                )
                conn.commit()
        rel_seconds = time.perf_counter() - rel_start

        if not keep_data:
            cleanup_postgres_run(conn, run_id)

        return EngineThroughput(
            users=throughput_phase(len(users), user_seconds),
            relationships=throughput_phase(len(relationships), rel_seconds),
            total=throughput_phase(len(users) + len(relationships), user_seconds + rel_seconds),
        )
    finally:
        conn.close()


def ensure_neo4j_schema(driver) -> None:
    with driver.session() as session:
        session.run("""
            CREATE INDEX write_throughput_user_lookup IF NOT EXISTS
            FOR (u:WriteThroughputUser) ON (u.run_id, u.user_id)
        """).consume()


def cleanup_neo4j_run(driver, run_id: str) -> None:
    with driver.session() as session:
        session.run(
            """
            CALL apoc.periodic.iterate(
                'MATCH (u:WriteThroughputUser {run_id: $run_id}) RETURN u',
                'DETACH DELETE u',
                {batchSize: 10000, parallel: true, params: {run_id: $run_id}}
            )
            """,
            run_id=run_id,
        ).consume()


def run_neo4j_throughput(
    run_id: str,
    users: Sequence[Tuple[int, str, int, str, str]],
    relationships: Sequence[Tuple[int, int, str]],
    batch_size: int,
    keep_data: bool,
) -> EngineThroughput:
    log.info("🕸️ Neo4j write throughput...")
    driver = GraphDatabase.driver(NEO4J["uri"], auth=NEO4J["auth"])
    try:
        ensure_neo4j_schema(driver)
        cleanup_neo4j_run(driver, run_id)

        user_query = """
            UNWIND $rows AS row
            CREATE (:WriteThroughputUser {
                run_id: $run_id,
                user_id: row.user_id,
                name: row.name,
                age: row.age,
                city: row.city,
                created_at: row.created_at
            })
        """
        rel_query = """
            UNWIND $rows AS row
            MATCH (u:WriteThroughputUser {run_id: $run_id, user_id: row.user_id})
            MATCH (v:WriteThroughputUser {run_id: $run_id, user_id: row.friend_id})
            CREATE (u)-[:WRITE_THROUGHPUT_FRIEND {since: row.since}]->(v)
        """

        with driver.session() as session:
            user_start = time.perf_counter()
            for batch in chunked(users, batch_size):
                rows = [
                    {
                        "user_id": row[0],
                        "name": row[1],
                        "age": row[2],
                        "city": row[3],
                        "created_at": row[4],
                    }
                    for row in batch
                ]
                session.run(user_query, run_id=run_id, rows=rows).consume()
            user_seconds = time.perf_counter() - user_start

            rel_start = time.perf_counter()
            for batch in chunked(relationships, batch_size):
                rows = [
                    {"user_id": row[0], "friend_id": row[1], "since": row[2]}
                    for row in batch
                ]
                session.run(rel_query, run_id=run_id, rows=rows).consume()
            rel_seconds = time.perf_counter() - rel_start

        if not keep_data:
            cleanup_neo4j_run(driver, run_id)

        return EngineThroughput(
            users=throughput_phase(len(users), user_seconds),
            relationships=throughput_phase(len(relationships), rel_seconds),
            total=throughput_phase(len(users) + len(relationships), user_seconds + rel_seconds),
        )
    finally:
        driver.close()


def run_for_config(
    config: str,
    workload_name: str,
    users_count: int,
    relationships_count: int,
    batch_size: int,
    seed: int,
    keep_data: bool,
    dry_run: bool,
    manage_docker: bool = True,
) -> Dict:
    if config not in CONFIGS:
        raise ValueError(f"Unknown config: {config}")

    run_id = f"{int(time.time())}_{workload_name}_{config}_{seed}"
    log.info("────────────────────────────────────────────────────────────")
    log.info("WRITE THROUGHPUT: %s / %s", workload_name.upper(), config.upper())
    log.info("users=%s relationships=%s batch_size=%s", users_count, relationships_count, batch_size)

    if dry_run:
        return {
            "config": config,
            "workload": workload_name,
            "run_id": run_id,
            "status": "dry-run",
            "postgres": None,
            "neo4j": None,
        }

    if manage_docker:
        docker = DockerManager(config_name=config, log=log)
        docker.stop()
        docker.start()
        if not docker.wait_for_containers(timeout=600):
            raise RuntimeError(f"Containers did not become ready for {config}")

    users = make_users(users_count)
    relationships = make_relationships(users_count, relationships_count, seed)

    pg = run_postgres_throughput(run_id, users, relationships, batch_size, keep_data)
    neo = run_neo4j_throughput(run_id, users, relationships, batch_size, keep_data)

    return {
        "config": config,
        "workload": workload_name,
        "run_id": run_id,
        "status": "success",
        "postgres": asdict(pg),
        "neo4j": asdict(neo),
    }


def save_results(results: Dict, output: Path | None) -> Path:
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    output_path = output or RESULTS_DIR / f"write_throughput_{int(time.time())}.json"
    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(results, f, ensure_ascii=False, indent=2)
    return output_path


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Write throughput benchmark for PostgreSQL vs Neo4j")
    parser.add_argument("--configs", nargs="+", default=list(CONFIGS), choices=CONFIGS)
    parser.add_argument(
        "--size-profile",
        choices=sorted(WRITE_SIZE_PROFILES),
        default=None,
        help="Run a predefined multi-size write workload profile. If omitted, uses --users/--relationships as one workload.",
    )
    parser.add_argument("--users", type=int, default=10_000, help="Number of user/node writes per config")
    parser.add_argument("--relationships", type=int, default=50_000, help="Number of relationship writes per config")
    parser.add_argument("--batch-size", type=int, default=1_000, help="Rows per write transaction")
    parser.add_argument("--seed", type=int, default=1728315512)
    parser.add_argument("--output", type=Path, default=None)
    parser.add_argument("--keep-data", action="store_true", help="Keep generated throughput data after the run")
    parser.add_argument("--dry-run", action="store_true", help="Print plan and write a dry-run result without Docker/DB writes")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if args.users <= 1:
        log.error("--users must be > 1")
        return 1
    if args.relationships < 0:
        log.error("--relationships must be >= 0")
        return 1
    if args.batch_size <= 0:
        log.error("--batch-size must be > 0")
        return 1

    if args.size_profile:
        workloads = list(WRITE_SIZE_PROFILES[args.size_profile])
    else:
        workloads = [{
            "name": "single",
            "users": args.users,
            "relationships": args.relationships,
        }]

    started_at = datetime.now(timezone.utc).isoformat()
    results = {
        "metadata": {
            "started_at": started_at,
            "users": args.users if not args.size_profile else None,
            "relationships": args.relationships if not args.size_profile else None,
            "size_profile": args.size_profile,
            "workloads": workloads,
            "batch_size": args.batch_size,
            "seed": args.seed,
            "configs": args.configs,
            "mode": "write_throughput",
            "operation_definition": "one inserted user row/node or one inserted relationship row/edge",
            "keep_data": args.keep_data,
            "dry_run": args.dry_run,
        },
        "results": {},
    }

    for workload in workloads:
        workload_name = workload["name"]
        results["results"][workload_name] = {
            "workload": workload,
            "configs": {},
        }

    for config in args.configs:
        if not args.dry_run:
            docker = DockerManager(config_name=config, log=log)
            docker.stop()
            docker.start()
            if not docker.wait_for_containers(timeout=600):
                raise RuntimeError(f"Containers did not become ready for {config}")

        for workload_idx, workload in enumerate(workloads):
            workload_name = workload["name"]
            config_result = run_for_config(
                config=config,
                workload_name=workload_name,
                users_count=workload["users"],
                relationships_count=workload["relationships"],
                batch_size=args.batch_size,
                seed=args.seed + workload_idx,
                keep_data=args.keep_data,
                dry_run=args.dry_run,
                manage_docker=False,
            )
            results["results"][workload_name]["configs"][config] = config_result

    output = save_results(results, args.output)
    log.info("💾 Write throughput results saved: %s", output)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
