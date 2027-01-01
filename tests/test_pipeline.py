"""Run the DAG's Python functions locally, substituting CSVs for the two stages."""
import csv
import runpy
import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

ROOT = Path(__file__).resolve().parents[1]


def read_csv(name):
    with (ROOT / "data" / name).open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.reader(stream)
        next(reader)
        return list(reader)


class ShiftTests(unittest.TestCase):
    def setUp(self):
        self.shifts = read_csv("shifts.csv")
        self.rates = read_csv("rates.csv")
        self.hook = MagicMock()

    def run_pipeline(self):
        # Identity decorators execute the real task bodies in order, without Airflow.
        sdk = MagicMock()
        sdk.dag.side_effect = lambda **kwargs: lambda fn: fn
        sdk.task.side_effect = lambda fn: fn
        provider = MagicMock()
        provider.SnowflakeHook.return_value = self.hook

        def get_records(sql):
            if "@ABY_S3_LAB.PUBLIC.LANDING/shifts.csv" in sql:
                return self.shifts
            self.assertIn("@ABY_S3_LAB.PUBLIC.GCS_RATES/rates.csv", sql)
            return self.rates

        self.hook.get_records.side_effect = get_records
        with patch.dict(sys.modules, {
            "airflow.sdk": sdk,
            "airflow.providers.snowflake.hooks.snowflake": provider,
        }):
            runpy.run_path(str(ROOT / "dags" / "beetek_etl.py"))
        provider.SnowflakeHook.assert_called_with(snowflake_conn_id="aby_cost_sf")
        self.hook.run.assert_called_once()
        args, kwargs = self.hook.run.call_args
        self.assertIn("MERGE INTO ABY_S3_LAB.PUBLIC.SHIFT_COSTS", args[0])
        self.assertIn("ON target.shift_id = source.shift_id", args[0])
        params = kwargs["parameters"]
        self.assertEqual(args[0].count("%s"), len(params))
        return [params[i:i + 5] for i in range(0, len(params), 5)]

    def test_sample(self):
        rows = self.run_pipeline()
        self.assertEqual([r[4] for r in rows], [320, 540, 210, 400, 240])
        self.assertEqual(len({r[0] for r in rows}), 5)
        self.assertEqual(sum(r[2] for r in rows), 40)
        self.assertEqual(sum(r[4] for r in rows), 1710)

    def test_updated_rate(self):
        self.rates[0][1] = "45"
        self.assertEqual(sum(r[4] for r in self.run_pipeline()), 1780)

    def check_failure(self, message):
        with self.assertRaisesRegex(ValueError, message):
            self.run_pipeline()
        self.hook.run.assert_not_called()

    def test_duplicate_shift(self):
        self.shifts.append(self.shifts[0])
        self.check_failure("Duplicate shift")

    def test_duplicate_rate(self):
        self.rates.append(self.rates[0])
        self.check_failure("Duplicate hospital")

    def test_missing_rate(self):
        self.rates.pop()
        self.check_failure("Missing hospital")

    def test_empty_batch(self):
        self.shifts.clear()
        self.check_failure("No shifts")

    def test_invalid_hours(self):
        self.shifts[0][2] = "0"
        self.check_failure("Nonpositive")

    def test_invalid_rate(self):
        self.rates[0][1] = "-10"
        self.check_failure("Nonpositive")
