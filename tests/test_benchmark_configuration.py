import sys
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts"
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

import benchmark_queries
from benchmark_runner import BenchmarkRunner
import dataset_manager
import init_database
import view_results
import write_throughput


class BenchmarkConfigurationTests(unittest.TestCase):
    def test_default_runner_uses_article_query_set_only(self):
        runner = BenchmarkRunner(seed=123)

        self.assertFalse(runner.count_only)
        self.assertFalse(runner.measure_compute)
        self.assertEqual(tuple(runner.query_runs_config), benchmark_queries.ARTICLE_QUERIES)

    def test_pack_result_reports_tail_after_first_row(self):
        runner = BenchmarkRunner(config={"friends_of_friends": 1}, seed=123)

        result = runner._pack_result(
            "query",
            times=[0.10, 0.20],
            avg_count=50,
            iterations=4,
            ttfr_times=[0.02, 0.05],
        )

        self.assertAlmostEqual(result["avg_time"], 0.15)
        self.assertAlmostEqual(result["ttfr_avg"], 0.035)
        self.assertAlmostEqual(result["tail_after_first_avg"], 0.115)
        self.assertEqual(result["avg_results_count"], 50)

    def test_postgres_count_wrapper_is_only_used_when_requested(self):
        runner = BenchmarkRunner(config={"friends_of_friends": 1}, seed=123)
        sql = "SELECT 1 AS value"

        wrapped = runner._wrap_pg_count_only(sql)

        self.assertIn("SELECT COUNT(*) AS _cnt FROM", wrapped)
        self.assertIn("SELECT 1 AS value", wrapped)

    def test_neo4j_count_wrapper_replaces_last_return(self):
        runner = BenchmarkRunner(config={"friends_of_friends": 1}, seed=123)
        query = """
            CALL () {
                MATCH (u:User)
                RETURN u
            }
            WITH u
            RETURN u.user_id AS user_id
        """

        wrapped = runner._wrap_neo_count_only(query)

        self.assertIn("RETURN u", wrapped)
        self.assertTrue(wrapped.strip().endswith("RETURN count(*) AS _cnt"))

    def test_dataset_manager_filters_query_runs_to_article_set(self):
        allowed = set(dataset_manager.ARTICLE_QUERY_NAMES)

        for size_config in dataset_manager.DATASETS_CONFIG_VARIED.values():
            self.assertLessEqual(set(size_config["query_runs"]), allowed)
            self.assertEqual(set(size_config["query_runs"]), allowed)

    def test_view_results_reads_avg_results_count_from_new_schema(self):
        sample = ROOT / "tests" / "fixtures" / "sample_result.json"

        aggregated = view_results.aggregate_files([sample])

        self.assertEqual(aggregated["metadata"]["dataset"], "sample")
        self.assertEqual(aggregated["postgres"]["friends_of_friends"]["results_count"], 100)
        self.assertAlmostEqual(aggregated["postgres"]["friends_of_friends"]["avg_time"], 0.015)

    def test_postgres_shortest_path_length_uses_bounded_bidirectional_bfs(self):
        query = benchmark_queries.POSTGRES_DEEP_QUERIES["shortest_path_length"]["query"].upper()
        runner = BenchmarkRunner(config={"shortest_path_length": 1}, seed=123)

        self.assertIn("A_REACH", query)
        self.assertIn("B_REACH", query)
        self.assertIn("A.DEPTH < 2", query)
        self.assertIn("B.DEPTH < 3", query)
        self.assertNotIn("ARRAY[", query)
        self.assertNotIn("ANY(", query)
        self.assertEqual(runner._build_pg_params("shortest_path_length", 10, 20), [10, 20])

    def test_postgres_schema_uses_logged_tables(self):
        import inspect

        source = inspect.getsource(init_database.PostgresInitializer.init_schema_with_indexes).upper()

        self.assertIn("CREATE TABLE USERS", source)
        self.assertIn("CREATE TABLE FRIENDSHIPS", source)
        self.assertNotIn("CREATE UNLOGGED TABLE", source)

    def test_runner_rejects_empty_or_mismatched_database_metrics(self):
        runner = BenchmarkRunner(config={"friends_of_friends": 1}, seed=123)

        runner.database_metrics = {
            "postgres": {"users_count": 0, "friendships_count": 0},
            "neo4j": {"users_count": 250000, "friendships_count": 10352126},
        }
        self.assertFalse(runner.validate_database_metrics())

        runner.database_metrics = {
            "postgres": {"users_count": 10, "friendships_count": 20},
            "neo4j": {"users_count": 10, "friendships_count": 21},
        }
        self.assertFalse(runner.validate_database_metrics())

        runner.database_metrics = {
            "postgres": {"users_count": 10, "friendships_count": 20},
            "neo4j": {"users_count": 10, "friendships_count": 20},
        }
        self.assertTrue(runner.validate_database_metrics())

    def test_write_throughput_generates_unique_relationships(self):
        rels = write_throughput.make_relationships(user_count=25, relationship_count=100, seed=123)

        self.assertEqual(len(rels), 100)
        self.assertEqual(len({(a, b) for a, b, _ in rels}), 100)
        self.assertTrue(all(a != b for a, b, _ in rels))

    def test_write_throughput_phase_calculates_ops_per_second(self):
        phase = write_throughput.throughput_phase(operations=500, seconds=2.5)

        self.assertEqual(phase.operations, 500)
        self.assertAlmostEqual(phase.seconds, 2.5)
        self.assertAlmostEqual(phase.ops_per_second, 200.0)

    def test_write_throughput_rejects_impossible_relationship_count(self):
        with self.assertRaises(ValueError):
            write_throughput.make_relationships(user_count=3, relationship_count=7, seed=123)

    def test_write_throughput_varied_profile_has_multiple_sizes(self):
        profile = write_throughput.WRITE_SIZE_PROFILES["varied"]

        self.assertGreater(len(profile), 1)
        self.assertEqual([item["name"] for item in profile], ["tiny", "small", "medium", "large"])
        self.assertTrue(all(item["users"] > 1 for item in profile))
        self.assertTrue(all(item["relationships"] > 0 for item in profile))


if __name__ == "__main__":
    unittest.main()
