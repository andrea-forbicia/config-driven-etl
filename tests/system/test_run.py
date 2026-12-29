"""The run command end to end on fixture datasets, BigQuery faked."""

import io
import json
import os
import tempfile
import unittest
from datetime import date, datetime
from pathlib import Path
from typing import IO, Any
from unittest import mock

import polars as pl
import yaml
from google.api_core.exceptions import NotFound
from google.cloud import bigquery
from typer.testing import CliRunner, Result

from config_driven_etl.bq_schema import (
    bigquery_rejected_schema,
    bigquery_schema,
)
from config_driven_etl.cli import app
from config_driven_etl.dataset_config import DatasetConfig
from config_driven_etl.transform import output_schema, rejected_schema
from fixture_outcomes import OUTCOMES, fixture_config, fixture_path


class FakeBigQuery:
    """In-memory stand-in for the few Client calls the pipeline makes.

    Loaded Parquet files are read back, so row counts and data are real.
    """

    project = "project"

    def __init__(self) -> None:
        self.tables: dict[str, bigquery.Table] = {}
        self.data: dict[str, pl.DataFrame] = {}
        self.job_configs: list[bigquery.LoadJobConfig] = []
        # Rows appended with load_table_from_json, per table.
        self.appended: dict[str, list[dict[str, Any]]] = {}

    def __enter__(self) -> "FakeBigQuery":
        return self

    def __exit__(self, *args: object) -> None:
        pass

    def get_table(self, table_id: str) -> bigquery.Table:
        base, _, day = table_id.partition("$")
        if day:
            return self._partition(base, day)
        if table_id not in self.tables:
            raise NotFound(f"Table {table_id} not found")
        table = self.tables[table_id]
        table._properties["numRows"] = str(self.data[table_id].height)
        return table

    def _partition(self, table_id: str, day: str) -> bigquery.Table:
        """The table$YYYYMMDD view: how many rows that day holds."""
        table = self.get_table(table_id)
        rows = self.data[table_id].filter(self._in_day(table_id, day)).height
        table._properties["numRows"] = str(rows)
        return table

    def _in_day(self, table_id: str, day: str) -> pl.Expr:
        partitioning = self.tables[table_id].time_partitioning
        assert partitioning is not None and partitioning.field is not None
        days = pl.col(partitioning.field).cast(pl.Date)
        return days.dt.strftime("%Y%m%d") == day

    def create_table(
        self, table: bigquery.Table, exists_ok: bool = False
    ) -> bigquery.Table:
        table_id = f"{table.project}.{table.dataset_id}.{table.table_id}"
        self.tables.setdefault(table_id, table)
        self.data.setdefault(table_id, pl.DataFrame())
        return table

    def load_table_from_file(
        self,
        file: IO[bytes],
        table_id: str,
        job_config: bigquery.LoadJobConfig,
    ) -> mock.MagicMock:
        self.job_configs.append(job_config)
        loaded = pl.read_parquet(io.BytesIO(file.read()))
        base, _, day = table_id.partition("$")
        if day:
            # A partition decorator replaces that day only.
            held = self.data[base]
            if held.is_empty():
                self.data[base] = loaded
            else:
                others = held.filter(~self._in_day(base, day))
                self.data[base] = pl.concat([others, loaded])
            self.tables[base].schema = job_config.schema
        else:
            # WRITE_TRUNCATE: the file and the job's schema replace
            # whatever the table held.
            self.data[table_id] = loaded
            self.tables[table_id].schema = job_config.schema
        job = mock.create_autospec(bigquery.LoadJob, instance=True)
        job.output_rows = loaded.height
        return job

    def load_table_from_json(
        self,
        rows: list[dict[str, Any]],
        table_id: str,
        job_config: bigquery.LoadJobConfig,
    ) -> mock.MagicMock:
        assert job_config.schema is not None
        names = [field.name for field in job_config.schema]
        for row in rows:
            # What BigQuery would receive: JSON with the schema's fields.
            assert set(json.loads(json.dumps(row))) == set(names), row
        self.appended.setdefault(table_id, []).extend(rows)
        job = mock.create_autospec(bigquery.LoadJob, instance=True)
        job.output_rows = len(rows)
        return job


class RunCommandTest(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.directory = Path(directory.name)
        # Settings reads .env from the working directory: never the repo's.
        self.addCleanup(os.chdir, Path.cwd())
        os.chdir(self.directory)
        environment = mock.patch.dict(
            os.environ,
            {
                "DATA_DIR": str(self.directory / "data"),
                "GCP_PROJECT_ID": "project",
                "BQ_DATASET": "dataset",
            },
            clear=True,
        )
        environment.start()
        self.addCleanup(environment.stop)
        self.bigquery = FakeBigQuery()
        factory = mock.patch(
            "config_driven_etl.cli._bigquery_client",
            return_value=self.bigquery,
        )
        factory.start()
        self.addCleanup(factory.stop)

    def run_dataset(self, name: str) -> Result:
        dataset = fixture_path(name)
        result = CliRunner().invoke(app, ["run", str(dataset)])
        self.assertEqual(result.exit_code, 0, result.output)
        return result

    def gated_dataset(
        self, name: str, csv: Path | None = None, **rules: object
    ) -> Path:
        """A copy of a fixture's YAML with rules set, and maybe its CSV."""
        config = fixture_config(name)
        updated = config.rules.model_copy(update=rules)
        # The loaded source path is absolute, so the copy works anywhere.
        gated = config.model_copy(update={"rules": updated})
        if csv is not None:
            source = config.source.model_copy(update={"path": csv})
            gated = gated.model_copy(update={"source": source})
        return self.write_config(gated, f"{name}_gated.yaml")

    def without_last_column(self, name: str) -> Path:
        """A copy of a fixture's YAML without its last, nullable column."""
        config = fixture_config(name)
        *columns, last = config.columns
        # Removing a nullable last column, then restoring it, is additive.
        self.assertTrue(last.nullable)
        older = config.model_copy(update={"columns": tuple(columns)})
        return self.write_config(older, f"{name}_older.yaml")

    def write_config(self, config: DatasetConfig, filename: str) -> Path:
        path = self.directory / filename
        path.write_text(
            yaml.safe_dump(config.model_dump(mode="json", exclude_none=True)),
            encoding="utf-8",
        )
        return path

    def partition_dataset(
        self, csv: Path | None = None, **target_options: object
    ) -> Path:
        """sensor_readings with write_mode partition, and maybe a new CSV."""
        config = fixture_config("sensor_readings")
        target = config.target.model_copy(
            update={"write_mode": "partition", **target_options}
        )
        config = config.model_copy(update={"target": target})
        if csv is not None:
            source = config.source.model_copy(update={"path": csv})
            config = config.model_copy(update={"source": source})
        return self.write_config(config, "sensor_readings_partition.yaml")

    def later_feed(self) -> Path:
        """Only the second day, one reading changed and one new."""
        csv = self.directory / "later.csv"
        csv.write_text(
            "Reading ID,Sensor,Timestamp,Temperature (C),Humidity,Online\n"
            "r010,s5,2026-01-02T02:00:00,-20.0,0,false\n"
            "r015,s6,2026-01-02T06:00:00,8.0,70,true\n",
            encoding="utf-8",
        )
        return csv

    def loaded_readings(self) -> pl.DataFrame:
        frame = self.bigquery.data["project.dataset.sensor_readings"]
        return frame.sort("reading_id")

    def table_schema(self, table: str) -> list[bigquery.SchemaField]:
        return list(self.bigquery.tables[f"project.dataset.{table}"].schema)

    def summary(self, result: Result) -> dict[str, Any]:
        """The run_finished line, without the log envelope."""
        line = json.loads(result.stderr.splitlines()[-1])
        for key in ["time", "level", "event"]:
            del line[key]
        return line

    def parquet(self, name: str) -> pl.DataFrame:
        path = self.directory / "data" / "processed" / name / f"{name}.parquet"
        return pl.read_parquet(path)

    def rejected(self, name: str) -> pl.DataFrame:
        directory = self.directory / "data" / "processed" / name
        return pl.read_parquet(directory / f"{name}.rejected.parquet")

    def rejected_row(self, name: str, row_number: int) -> dict[str, Any]:
        rows = self.rejected(name).filter(pl.col("row_number") == row_number)
        (row,) = rows.rows(named=True)
        return row

    def events(self, result: Result) -> list[dict[str, Any]]:
        """The events before the run_finished line every command ends with."""
        lines = result.stderr.splitlines()
        *events, summary = [json.loads(line) for line in lines]
        self.assertEqual(summary["event"], "run_finished")
        return events

    def assert_matches_outcome(self, name: str, result: Result) -> None:
        """Parquet, loaded table and transform event match the fixture."""
        config = fixture_config(name)
        outcome = OUTCOMES[name]
        frame = self.parquet(name)
        self.assertEqual(frame.schema, output_schema(config))
        self.assertEqual(frame.height, outcome.rows_valid)
        rejected = self.rejected(name)
        self.assertEqual(rejected.schema, rejected_schema(config))
        self.assertEqual(rejected.height, outcome.rows_rejected)
        transform = self.events(result)[1]
        self.assertEqual(
            (
                transform["rows_in"],
                transform["rows_out"],
                transform["rows_rejected"],
            ),
            (outcome.rows_in, outcome.rows_valid, outcome.rows_rejected),
        )
        self.assertEqual(transform["rejections"], outcome.rejections)
        self.assertEqual(
            transform["dropped_columns"], list(outcome.dropped_columns)
        )
        loaded = self.bigquery.data[f"project.dataset.{config.target.table}"]
        self.assertTrue(loaded.equals(frame))

    def test_sensor_readings(self) -> None:
        result = self.run_dataset("sensor_readings")

        self.assert_matches_outcome("sensor_readings", result)
        self.assertEqual(
            self.parquet("sensor_readings").rows(),
            [
                ("r001", "s1", datetime(2026, 1, 1, 0), 21.5, 40, True),
                ("r002", "s1", datetime(2026, 1, 1, 1), 22.0, 41, False),
                ("r003", "s2", datetime(2026, 1, 1, 0), None, 55, True),
                ("r010", "s5", datetime(2026, 1, 2, 2), -50.0, 0, False),
                ("r011", "s5", datetime(2026, 1, 2, 3), None, 61, True),
            ],
        )
        self.assertEqual(
            self.rejected_row("sensor_readings", 7),
            {
                "row_number": 7,
                "reasons": ["humidity_pct: invalid int"],
                "raw": {
                    "reading_id": "r007",
                    "sensor_id": "s3",
                    "measured_at": "2026-01-01T04:00:00",
                    "temperature_c": "18.4",
                    "humidity_pct": "abc",
                    "is_online": "true",
                },
            },
        )
        (job_config,) = self.bigquery.job_configs
        partitioning = job_config.time_partitioning
        assert partitioning is not None
        self.assertEqual(partitioning.field, "measured_at")
        self.assertEqual(job_config.clustering_fields, ["sensor_id"])

    def test_library_loans(self) -> None:
        result = self.run_dataset("library_loans")

        self.assert_matches_outcome("library_loans", result)
        frame = self.parquet("library_loans")
        self.assertEqual(frame["loan_id"].to_list(), [1001, 1002, 1005, 1010])
        self.assertEqual(frame["branch_code"].to_list()[0], "007")
        self.assertEqual(frame["title"].to_list()[1], "Guerra; pace")
        self.assertEqual(frame["title"].to_list()[2], "Caf� society")
        self.assertIsNone(frame["title"].to_list()[3])
        self.assertEqual(frame["loan_date"].to_list()[0], date(2026, 2, 3))
        self.assertEqual(
            self.rejected_row("library_loans", 4)["raw"]["title"],
            "Dune\nPart Two",
        )
        # Row 4 spans two lines, so this record is on line 8 of the file.
        self.assertEqual(
            self.rejected_row("library_loans", 6),
            {
                "row_number": 6,
                "reasons": ["fine_eur: below min"],
                "raw": {
                    "loan_id": "1006",
                    "branch_code": "031",
                    "title": "Emma",
                    "loan_date": "09/02/2026",
                    "due_date": "23/02/2026",
                    "fine_eur": "-1.00",
                    "renewals": "0",
                },
            },
        )
        loaded = self.bigquery.data["project.dataset.library_loans_rejected"]
        self.assertTrue(loaded.equals(self.rejected("library_loans")))
        valid_job, rejected_job = self.bigquery.job_configs
        self.assertIsNone(valid_job.time_partitioning)
        self.assertEqual(
            rejected_job.schema,
            bigquery_rejected_schema(fixture_config("library_loans")),
        )

    def test_second_run_leaves_the_same_state(self) -> None:
        self.run_dataset("library_loans")
        first = self.parquet("library_loans")
        first_rejected = self.rejected("library_loans")
        first_loaded = dict(self.bigquery.data)

        self.run_dataset("library_loans")

        self.assertTrue(self.parquet("library_loans").equals(first))
        self.assertTrue(self.rejected("library_loans").equals(first_rejected))
        self.assertEqual(
            sorted(self.bigquery.data),
            [
                "project.dataset.library_loans",
                "project.dataset.library_loans_rejected",
            ],
        )
        for table_id, frame in self.bigquery.data.items():
            with self.subTest(table=table_id):
                self.assertTrue(frame.equals(first_loaded[table_id]))

    def test_partition_run_keeps_the_days_not_in_the_file(self) -> None:
        first = CliRunner().invoke(app, ["run", str(self.partition_dataset())])
        self.assertEqual(first.exit_code, 0, first.output)
        before = self.loaded_readings()
        self.assertEqual(before.height, OUTCOMES["sensor_readings"].rows_valid)

        later = self.partition_dataset(self.later_feed())
        second = CliRunner().invoke(app, ["run", str(later)])

        self.assertEqual(second.exit_code, 0, second.output)
        loaded = self.loaded_readings()
        january_first = date(2026, 1, 1)
        # The older day is exactly as the first run left it.
        self.assertTrue(
            loaded.filter(
                pl.col("measured_at").dt.date() == january_first
            ).equals(
                before.filter(pl.col("measured_at").dt.date() == january_first)
            )
        )
        # The overlapping day holds only what the second file has.
        newer = loaded.filter(pl.col("measured_at").dt.date() > january_first)
        self.assertEqual(newer["reading_id"].to_list(), ["r010", "r015"])
        self.assertEqual(newer["temperature_c"].to_list(), [-20.0, 8.0])
        self.assertEqual(loaded.height, 5)
        self.assertEqual(
            [
                self.events(first)[2]["partitions"],
                self.events(second)[2]["partitions"],
            ],
            [["20260101", "20260102"], ["20260102"]],
        )

    def test_rolling_feed_keeps_its_complete_first_day(self) -> None:
        # The first run holds all of January 1st; the feed has since moved
        # on and only covers the end of that day.
        first = CliRunner().invoke(app, ["run", str(self.partition_dataset())])
        self.assertEqual(first.exit_code, 0, first.output)
        before = self.loaded_readings()
        csv = self.directory / "rolling.csv"
        csv.write_text(
            "Reading ID,Sensor,Timestamp,Temperature (C),Humidity,Online\n"
            "r002,s1,2026-01-01T01:00:00,22.0,41,false\n"
            "r010,s5,2026-01-02T02:00:00,-20.0,0,false\n",
            encoding="utf-8",
        )
        rolling = self.partition_dataset(csv, skip_first_partition=True)

        second = CliRunner().invoke(app, ["run", str(rolling)])

        self.assertEqual(second.exit_code, 0, second.output)
        loaded = self.loaded_readings()
        first_day = pl.col("measured_at").dt.date() == date(2026, 1, 1)
        self.assertEqual(before.filter(first_day).height, 3)
        self.assertTrue(
            loaded.filter(first_day).equals(before.filter(first_day))
        )
        self.assertEqual(
            loaded.filter(~first_day)["reading_id"].to_list(), ["r010"]
        )
        load = self.events(second)[2]
        self.assertEqual(
            (load["rows_in"], load["rows_out"], load["rows_skipped"]),
            (2, 1, 1),
        )
        self.assertEqual(load["partitions"], ["20260102"])

    def test_partition_rerun_of_the_same_file_leaves_the_same_state(
        self,
    ) -> None:
        later = self.partition_dataset(self.later_feed())
        first_run = CliRunner().invoke(
            app, ["run", str(self.partition_dataset())]
        )
        self.assertEqual(first_run.exit_code, 0, first_run.output)

        states = []
        for _ in range(2):
            result = CliRunner().invoke(app, ["run", str(later)])
            self.assertEqual(result.exit_code, 0, result.output)
            states.append(self.loaded_readings())

        self.assertTrue(states[0].equals(states[1]))
        self.assertEqual(states[0].height, 5)

    def test_logged_rejected_file_is_the_rejected_parquet(self) -> None:
        result = self.run_dataset("library_loans")

        transform = self.events(result)[1]
        path = self.directory / "data" / transform["rejected_file"]
        self.assertTrue(
            pl.read_parquet(path).equals(self.rejected("library_loans"))
        )

    def test_quality_gate_leaves_the_tables_untouched(self) -> None:
        self.run_dataset("library_loans")
        loaded = dict(self.bigquery.data)
        jobs = len(self.bigquery.job_configs)
        outcome = OUTCOMES["library_loans"]
        limit = outcome.rows_rejected / outcome.rows_in / 2
        dataset = self.gated_dataset("library_loans", max_rejected_ratio=limit)

        result = CliRunner().invoke(app, ["run", str(dataset)])

        self.assertEqual(result.exit_code, 7, result.output)
        # Same data could also mean a second identical load: count jobs.
        self.assertEqual(len(self.bigquery.job_configs), jobs)
        self.assertEqual(sorted(self.bigquery.data), sorted(loaded))
        for table_id, frame in self.bigquery.data.items():
            with self.subTest(table=table_id):
                self.assertTrue(frame.equals(loaded[table_id]))
        directory = self.directory / "data" / "processed" / "library_loans"
        self.assertEqual(
            [path.name for path in directory.iterdir()],
            ["library_loans.rejected.parquet"],
        )
        self.assertEqual(
            self.rejected("library_loans").height, outcome.rows_rejected
        )

    def test_added_nullable_column_extends_both_tables(self) -> None:
        name = "library_loans"
        config = fixture_config(name)
        older = self.without_last_column(name)
        result = CliRunner().invoke(app, ["run", str(older)])
        self.assertEqual(result.exit_code, 0, result.output)

        result = self.run_dataset(name)

        last = config.columns[-1].name
        load = self.events(result)[-1]
        self.assertEqual(
            (load["schema_changes"], load["rejected_schema_changes"]),
            (
                [f"{last}: added as NULLABLE"],
                [f"raw.{last}: added as NULLABLE"],
            ),
        )
        self.assertEqual(
            self.table_schema(config.target.table), bigquery_schema(config)
        )
        assert config.target.rejected_table is not None
        self.assertEqual(
            self.table_schema(config.target.rejected_table),
            bigquery_rejected_schema(config),
        )

    def test_removed_column_leaves_the_tables_untouched(self) -> None:
        name = "library_loans"
        self.run_dataset(name)
        loaded = dict(self.bigquery.data)
        jobs = len(self.bigquery.job_configs)
        older = self.without_last_column(name)

        result = CliRunner().invoke(app, ["run", str(older)])

        self.assertEqual(result.exit_code, 9, result.output)
        failure = self.events(result)[-1]
        last = fixture_config(name).columns[-1].name
        self.assertEqual(failure["category"], "schema_drift")
        self.assertIn(f"{last}: removed", failure["error"])
        self.assertIn(f"raw.{last}: removed", failure["error"])
        self.assertEqual(len(self.bigquery.job_configs), jobs)
        for table_id, frame in self.bigquery.data.items():
            with self.subTest(table=table_id):
                self.assertTrue(frame.equals(loaded[table_id]))

    def test_allow_schema_change_removes_the_column(self) -> None:
        name = "library_loans"
        self.run_dataset(name)
        older = self.without_last_column(name)

        result = CliRunner().invoke(
            app, ["run", str(older), "--allow-schema-change"]
        )

        self.assertEqual(result.exit_code, 0, result.output)
        config = fixture_config(name)
        last = config.columns[-1].name
        load = self.events(result)[-1]
        self.assertEqual(
            (load["schema_changes"], load["rejected_schema_changes"]),
            ([f"{last}: removed"], [f"raw.{last}: removed"]),
        )
        table = self.table_schema(config.target.table)
        self.assertNotIn(last, [field.name for field in table])
        loaded = self.bigquery.data[f"project.dataset.{config.target.table}"]
        self.assertNotIn(last, loaded.columns)

    def test_header_only_source_leaves_the_tables_untouched(self) -> None:
        self.run_dataset("library_loans")
        loaded = dict(self.bigquery.data)
        jobs = len(self.bigquery.job_configs)
        source = fixture_config("library_loans").source.path
        assert source is not None
        header = source.read_bytes().splitlines(keepends=True)[0]
        csv = self.directory / "header_only.csv"
        csv.write_bytes(header)
        dataset = self.gated_dataset(
            "library_loans", csv, max_rejected_ratio=0.01, min_rows=1
        )

        result = CliRunner().invoke(app, ["run", str(dataset)])

        # Without min_rows this would truncate both tables to zero rows.
        self.assertEqual(result.exit_code, 7, result.output)
        self.assertEqual(len(self.bigquery.job_configs), jobs)
        for table_id, frame in self.bigquery.data.items():
            with self.subTest(table=table_id):
                self.assertTrue(frame.equals(loaded[table_id]))
        summary = self.summary(result)
        self.assertEqual(summary["category"], "quality_gate")
        (failure,) = [
            json.loads(line)
            for line in result.stderr.splitlines()
            if '"run_failed"' in line
        ]
        self.assertIn("0 valid rows, below rules.min_rows 1", failure["error"])
        self.assertNotIn("max_rejected_ratio", failure["error"])

    def test_audit_table_gets_one_row_per_run(self) -> None:
        os.environ["BQ_AUDIT_TABLE"] = "etl_runs"
        gated = self.gated_dataset("library_loans", max_rejected_ratio=0.0)

        runs = [
            self.run_dataset("sensor_readings"),
            CliRunner().invoke(app, ["run", str(gated)]),
            self.run_dataset("sensor_readings"),
        ]

        self.assertEqual([run.exit_code for run in runs], [0, 7, 0])
        rows = self.bigquery.appended["project.dataset.etl_runs"]
        self.assertEqual(rows, [self.summary(run) for run in runs])
        self.assertEqual(
            [(row["dataset"], row["outcome"]) for row in rows],
            [
                ("sensor_readings", "success"),
                ("library_loans", "failed"),
                ("sensor_readings", "success"),
            ],
        )
        self.assertEqual(len({row["run_id"] for row in rows}), 3)
        failed = rows[1]
        self.assertEqual(
            (failed["category"], failed["failed_stage"]),
            ("quality_gate", "transform"),
        )

    def test_logs_one_line_per_stage(self) -> None:
        result = self.run_dataset("sensor_readings")

        events = self.events(result)
        self.assertEqual(
            [event["stage"] for event in events],
            ["extract", "transform", "load"],
        )
        # One run_id ties the stage lines to the summary.
        self.assertEqual(len({event["run_id"] for event in events}), 1)

    def test_pretty_log_format(self) -> None:
        os.environ["LOG_FORMAT"] = "pretty"
        outcome = OUTCOMES["library_loans"]

        result = self.run_dataset("library_loans")

        extract, transform, load, run = result.stderr.splitlines()
        self.assertRegex(extract, r"^\d\d:\d\d:\d\d  extract  ")
        self.assertIn(f"out {outcome.rows_in}", extract)
        self.assertIn(
            f"in {outcome.rows_in}  out {outcome.rows_valid}  "
            f"rejected {outcome.rows_rejected}  (",
            transform,
        )
        self.assertIn("  dropped 'Internal Note'  ", transform)
        self.assertIn(
            f"rejected loaded {outcome.rows_rejected} into "
            "library_loans_rejected",
            load,
        )
        self.assertRegex(
            run, r"  run        library_loans  success  exit 0  .*run \w{32}$"
        )
        # The table in BigQuery is the same as with JSON logs.
        self.assertTrue(
            self.bigquery.data["project.dataset.library_loans"].equals(
                self.parquet("library_loans")
            )
        )


if __name__ == "__main__":
    unittest.main()
