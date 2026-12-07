import csv
import json
import logging
from pathlib import Path
import random
import re
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1] / "scripts"))
from benchmark_runner import BenchmarkRunner, WARMUP_ITERATIONS, log

QUERY = "mutual_reachable_3hop"
SEED = 1117381266
RUNS = WARMUP_ITERATIONS + 5


class AttemptFailures(logging.Handler):
    def __init__(self):
        super().__init__(logging.WARNING)
        self.failures = {}

    def emit(self, record):
        message = record.getMessage()
        match = re.search(r"итер\.(\d+)", message)
        if match and QUERY in message:
            self.failures[int(match[1])] = "timeout" if "TIMEOUT" in message else "error"


def get_pairs(runner):
    path = HERE / "pairs.json"
    if path.exists():
        return json.loads(path.read_text(encoding="utf-8"))["pairs"]

    with Path("generated/users.csv").open(encoding="utf-8-sig", newline="") as source:
        users = [int(row["user_id"]) for row in csv.DictReader(source)]
    assert len(users) == len(set(users)) == 500_000
    candidates = random.Random(SEED).sample(users, 100)
    with runner.connect_neo4j() as driver, driver.session() as session:
        eligible = {row["id"] for row in session.run(
            "UNWIND $ids AS id MATCH (u:User {user_id: id}) "
            "WHERE EXISTS { MATCH (u)-[:FRIENDS_WITH]-() } RETURN id",
            ids=candidates,
        )}
    selected = [user for user in candidates if user in eligible][:2 * RUNS]
    pairs = list(zip(selected[::2], selected[1::2]))
    assert len(pairs) == RUNS
    with path.open("x", encoding="utf-8") as target:
        json.dump({"seed": SEED, "warmup": WARMUP_ITERATIONS, "pairs": pairs}, target, indent=2)
    return pairs


def main(config):
    runner = BenchmarkRunner(dataset="x-large", config={QUERY: RUNS}, docker_config=config, seed=SEED)
    pg = runner.connect_postgres()
    with pg, pg.cursor() as cursor:
        cursor.execute("SELECT (SELECT count(*) FROM users), (SELECT count(*) FROM friendships)")
        pg_users, pg_edges = cursor.fetchone()
    pg.close()
    with runner.connect_neo4j() as driver, driver.session() as session:
        neo_users = session.run("MATCH (u:User) RETURN count(u)").single()[0]
        neo_edges = session.run("MATCH ()-[r:FRIENDS_WITH]->() RETURN count(r)").single()[0]
    runner.database_metrics = {
        "postgres": {"users_count": pg_users, "friendships_count": pg_edges},
        "neo4j": {"users_count": neo_users, "friendships_count": neo_edges},
    }
    assert runner.validate_database_metrics()
    for engine in ("postgres", "neo4j"):
        metrics = runner.database_metrics[engine]
        assert metrics["users_count"] == 500_000 and metrics["friendships_count"] == 43_468_208
    pairs = get_pairs(runner)
    assert len(pairs) == RUNS and len({user for pair in pairs for user in pair}) == 2 * RUNS
    runner.user_pair_manager.user_pairs[QUERY] = pairs
    metadata = runner.results["metadata"]
    metadata["database_metrics"] = runner.database_metrics
    metadata["query_inputs"] = pairs
    metadata["testing_methodology"]["user_selection"] = "fixed pairs sampled from all CSV users with edges"
    metadata["testing_methodology"]["user_pair_generation"] = "seeded Python sample without replacement"

    failures = AttemptFailures()
    log.addHandler(failures)
    for engine, run in (("postgres", runner.run_postgres_benchmarks), ("neo4j", runner.run_neo4j_benchmarks)):
        failures.failures.clear()
        assert run(), f"{engine} benchmark did not complete"
        result = runner.results[engine][QUERY]
        attempts = []
        times = iter(result["times"])
        for index, pair in enumerate(pairs, start=1):
            warmup = index <= WARMUP_ITERATIONS
            status = failures.failures.get(index, "completed")
            attempts.append({"iteration": index, "pair": pair, "warmup": warmup, "status": status,
                             "seconds": next(times) if status == "completed" and not warmup else None})
        assert next(times, None) is None
        assert sum(row["status"] == "timeout" for row in attempts) == result.get("timeout_hits", 0)
        result["attempts"] = attempts
        runner.save_results(HERE / f"{config}.json")


if __name__ == "__main__":
    main(sys.argv[1])
