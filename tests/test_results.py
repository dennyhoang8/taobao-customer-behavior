import csv
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "visualizations" / "results"


def load(name):
    path = RESULTS / name / f"{name}.csv"
    with path.open(encoding="utf-8-sig", newline="") as file:
        return list(csv.DictReader(file))


class TestTaobaoResults(unittest.TestCase):

    def test_all_seven_outputs_exist(self):
        names = [
            "view_conversion",
            "cart_abandonment",
            "hourly_activity",
            "hourly_conversion",
            "daily_trends",
            "category_opportunities",
            "cart_abandonment_comparison"
        ]
        for name in names:
            self.assertTrue(load(name), name)

    def test_data_quality(self):
        files = list(
            (ROOT / "documentation" / "data_quality").glob("*.csv")
        )
        self.assertTrue(files)

        for path in files:
            with path.open(encoding="utf-8-sig") as file:
                metrics = {
                    row["metric"]: int(row["value"])
                    for row in csv.DictReader(file)
                }

            self.assertEqual(
                metrics["raw_records"]
                - metrics["invalid_records"]
                - metrics["exact_duplicates"],
                metrics["clean_records"]
            )
            self.assertEqual(metrics["raw_records"], 100150807)
            self.assertEqual(metrics["clean_records"], 100095182)

    def test_daily_totals(self):
        rows = load("daily_trends")
        self.assertEqual(len(rows), 9)
        self.assertEqual(
            sum(int(r["total_events"]) for r in rows),
            100095182
        )

    def test_hourly_totals(self):
        rows = load("hourly_activity")
        self.assertEqual(len(rows), 24)
        self.assertEqual(
            {int(r["event_hour"]) for r in rows},
            set(range(24))
        )
        self.assertEqual(
            sum(int(r["total_events"]) for r in rows),
            100095182
        )

    def test_behavior_totals(self):
        for name in ["daily_trends", "hourly_activity"]:
            for row in load(name):
                total = sum(
                    int(row[c])
                    for c in ["views", "carts", "favorites", "purchases"]
                )
                self.assertEqual(total, int(row["total_events"]))

    def test_view_conversion(self):
        row = load("view_conversion")[0]
        n = int(row["eligible_views"])
        c24 = int(row["purchases_24h"])
        c48 = int(row["purchases_48h"])

        self.assertTrue(0 <= c24 <= c48 <= n)

        for hours, count in [(24, c24), (48, c48)]:
            self.assertAlmostEqual(
                float(row[f"conversion_{hours}h_pct"]),
                100 * count / n,
                places=4
            )

    def test_cart_abandonment_comparison(self):
        rows = load("cart_abandonment_comparison")
        self.assertEqual(
            len(rows),
            len({r["category_id"] for r in rows})
        )

        for row in rows:
            n = int(row["eligible_carts"])
            c24 = int(row["converted_24h"])
            c48 = int(row["converted_48h"])

            self.assertGreaterEqual(n, 1000)
            self.assertTrue(0 <= c24 <= c48 <= n)

            self.assertEqual(
                int(row["additional_conversions"]), c48 - c24
            )

            for hours, count in [(24, c24), (48, c48)]:
                self.assertEqual(
                    int(row[f"unconverted_{hours}h"]), n - count
                )
                self.assertAlmostEqual(
                    float(row[f"abandonment_{hours}h_pct"]),
                    100 * (n - count) / n,
                    places=4
                )

    def test_cart_results_consistency(self):
        original = {
            r["category_id"]: r
            for r in load("cart_abandonment")
        }

        comparison = {
            r["category_id"]: r
            for r in load("cart_abandonment_comparison")
        }

        self.assertEqual(set(original), set(comparison))

        for category, row in comparison.items():
            old = original[category]
            self.assertEqual(
                int(old["eligible_carts"]),
                int(row["eligible_carts"])
            )
            self.assertEqual(
                int(old["converted_carts"]),
                int(row["converted_48h"])
            )
            self.assertEqual(
                int(old["unconverted_carts"]),
                int(row["unconverted_48h"])
            )
            self.assertEqual(
                float(old["abandonment_pct"]),
                float(row["abandonment_48h_pct"])
            )


if __name__ == "__main__":
    unittest.main(verbosity=2)
