import sys
import unittest
from pathlib import Path

import numpy as np


ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts"
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

import benchmark_queries
import data_generator
import make_bench_charts


class QueryAndGeneratorTests(unittest.TestCase):
    def test_article_query_groups_are_three_by_three(self):
        self.assertEqual(len(benchmark_queries.ARTICLE_NEO4J_QUERIES), 3)
        self.assertEqual(len(benchmark_queries.ARTICLE_POSTGRES_QUERIES), 3)
        self.assertEqual(len(benchmark_queries.ARTICLE_QUERIES), 6)

    def test_limited_production_queries_have_deterministic_limits(self):
        pg_fof = benchmark_queries.POSTGRES_QUERIES["friends_of_friends"]["query"].upper()
        neo_fof = benchmark_queries.NEO4J_QUERIES["friends_of_friends"]["query"].upper()
        pg_recs = benchmark_queries.POSTGRES_QUERIES["friend_recommendations"]["query"].upper()
        neo_recs = benchmark_queries.NEO4J_QUERIES["friend_recommendations"]["query"].upper()

        self.assertIn("ORDER BY FOF", pg_fof)
        self.assertIn("LIMIT 100", pg_fof)
        self.assertIn("ORDER BY FOF", neo_fof)
        self.assertIn("LIMIT 100", neo_fof)
        self.assertIn("ORDER BY COMMON_FRIENDS DESC, CANDIDATE ASC", pg_recs)
        self.assertIn("LIMIT 50", pg_recs)
        self.assertIn("ORDER BY COMMON_FRIENDS DESC, CANDIDATE ASC", neo_recs)
        self.assertIn("LIMIT 50", neo_recs)

    def test_cohort_analysis_uses_same_directed_edge_semantics(self):
        pg = benchmark_queries.POSTGRES_ANALYTICAL_QUERIES["cohort_analysis"]["query"]
        neo = benchmark_queries.NEO4J_ANALYTICAL_QUERIES["cohort_analysis"]["query"]

        self.assertIn("JOIN friendships f ON u.user_id = f.user_id", pg)
        self.assertIn("-[r:FRIENDS_WITH]->", neo)

    def test_seeded_generator_is_reproducible_for_ba_edges(self):
        data_generator.set_seed(42)
        u1, v1 = data_generator.fast_ba_prealloc(20, 2)
        data_generator.set_seed(42)
        u2, v2 = data_generator.fast_ba_prealloc(20, 2)

        np.testing.assert_array_equal(u1, u2)
        np.testing.assert_array_equal(v1, v2)

    def test_article_chart_query_selection_matches_benchmark_query_selection(self):
        self.assertEqual(tuple(make_bench_charts.FEATURED_NEO4J), benchmark_queries.ARTICLE_NEO4J_QUERIES)
        self.assertEqual(tuple(make_bench_charts.FEATURED_PG), benchmark_queries.ARTICLE_POSTGRES_QUERIES)


if __name__ == "__main__":
    unittest.main()
