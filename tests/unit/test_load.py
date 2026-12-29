import os
import stat
import tempfile
import unittest
from collections.abc import Callable
from datetime import date, datetime
from pathlib import Path
from typing import IO
from unittest import mock

import polars as pl
import pyarrow.parquet as pq
import requests
from google.api_core.exceptions import BadRequest, Forbidden, NotFound
from google.auth.exceptions import RefreshError
from google.cloud import bigquery

from config_driven_etl.bq_schema import (
    TableSpec,
    rejected_table_spec,
    table_spec,
)
from config_driven_etl.dataset_config import (
    DatasetConfig,
)
from config_driven_etl.extract import scan_raw_csv
from config_driven_etl.load import (
    LoadError,
    ParquetOutput,
    append_rows,
    bigquery_table_id,
    ensure_table,
    load_parquet,
    load_parquet_partitions,
    parquet_row_count,
    processed_parquet_path,
    rejected_parquet_path,
    table_label,
    verify_parquet,
    verify_partition_rows,
    verify_table_rows,
    write_parquet,
    write_parquet_files,
)
from config_driven_etl.transform import output_schema, transform
from fixture_outcomes import OUTCOMES, fixture_config


def typed_frame() -> pl.LazyFrame:
    return pl.LazyFrame(
        {
            "s": ["a", None],
            "i": [1, 2],
            "f": [1.5, None],
            "b": [True, False],
            "d": [date(2026, 1, 2), None],
            "t": [datetime(2026, 1, 2, 3, 4, 5, 6), None],
        },
        schema={
            "s": pl.String,
            "i": pl.Int64,
            "f": pl.Float64,
            "b": pl.Boolean,
            "d": pl.Date,
            "t": pl.Datetime("us"),
        },
    )


class ProcessedParquetPathTest(unittest.TestCase):
    def test_path_under_processed_directory(self) -> None:
        self.assertEqual(
            processed_parquet_path(Path("data"), "sample"),
            Path("data") / "processed" / "sample" / "sample.parquet",
        )

    def test_rejected_path_next_to_the_processed_file(self) -> None:
        self.assertEqual(
            rejected_parquet_path(Path("data"), "sample"),
            Path("data") / "processed" / "sample" / "sample.rejected.parquet",
        )

    def test_a_dataset_named_rejected_keeps_two_paths(self) -> None:
        self.assertNotEqual(
            rejected_parquet_path(Path("data"), "rejected"),
            processed_parquet_path(Path("data"), "rejected"),
        )


class WriteParquetTest(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.dir = Path(directory.name)
        self.destination = self.dir / "processed" / "sample" / "x.parquet"

    def test_writes_every_row_and_type(self) -> None:
        write_parquet(typed_frame().collect(), self.destination)

        written = pl.read_parquet(self.destination)
        self.assertEqual(written.schema, typed_frame().collect_schema())
        self.assertTrue(written.equals(typed_frame().collect()))

    def test_uses_snappy_compression(self) -> None:
        write_parquet(typed_frame().collect(), self.destination)

        metadata = pq.ParquetFile(self.destination).metadata
        codecs = {
            metadata.row_group(group).column(column).compression
            for group in range(metadata.num_row_groups)
            for column in range(metadata.num_columns)
        }
        self.assertEqual(codecs, {"SNAPPY"})

    def test_replaces_the_previous_output(self) -> None:
        write_parquet(typed_frame().collect(), self.destination)

        write_parquet(pl.DataFrame({"other": [7]}), self.destination)

        self.assertEqual(pl.read_parquet(self.destination).rows(), [(7,)])

    def failing_write(self) -> mock.MagicMock:
        """Make the Parquet writer leave a partial file, then fail."""

        def write(frame: pl.DataFrame, file: Path, **options: object) -> None:
            Path(file).write_bytes(b"PAR1 partial")
            raise OSError("No space left on device")

        patcher = mock.patch.object(
            pl.DataFrame, "write_parquet", autospec=True, side_effect=write
        )
        self.addCleanup(patcher.stop)
        return patcher.start()

    def test_failed_write_keeps_the_previous_output(self) -> None:
        write_parquet(typed_frame().collect(), self.destination)
        writer = self.failing_write()

        with self.assertRaises(LoadError) as context:
            write_parquet(pl.DataFrame({"a": [1]}), self.destination)

        self.assertTrue(
            str(context.exception).startswith(
                f"{self.destination}: cannot write Parquet: "
            )
        )
        writer.assert_called_once()
        self.assertIn("No space left on device", str(context.exception))
        self.assertEqual(pl.read_parquet(self.destination).height, 2)
        self.assertEqual(
            list(self.destination.parent.iterdir()), [self.destination]
        )

    def test_polars_write_error_keeps_the_previous_output(self) -> None:
        write_parquet(typed_frame().collect(), self.destination)
        # Parquet has no Object type, so Polars fails during the write.
        unwritable = pl.DataFrame({"o": [object()]}, schema={"o": pl.Object})

        with self.assertRaises(LoadError) as context:
            write_parquet(unwritable, self.destination)

        self.assertIn("Object", str(context.exception))
        self.assertEqual(pl.read_parquet(self.destination).height, 2)
        self.assertEqual(
            list(self.destination.parent.iterdir()), [self.destination]
        )

    def test_failed_first_write_leaves_no_file(self) -> None:
        self.failing_write()

        with self.assertRaises(LoadError):
            write_parquet(pl.DataFrame({"a": [1]}), self.destination)

        self.assertEqual(list(self.destination.parent.iterdir()), [])

    def test_unwritable_directory_raises_load_error(self) -> None:
        blocker = self.dir / "processed"
        blocker.write_text("a file, not a directory", encoding="utf-8")

        with self.assertRaises(LoadError) as context:
            write_parquet(typed_frame().collect(), self.destination)

        self.assertIn("cannot write Parquet", str(context.exception))

    def test_empty_frame_keeps_its_schema(self) -> None:
        write_parquet(typed_frame().head(0).collect(), self.destination)

        written = pl.read_parquet(self.destination)
        self.assertEqual(written.height, 0)
        self.assertEqual(written.schema, typed_frame().collect_schema())


def typed_config() -> DatasetConfig:
    """Config whose output schema is the schema of typed_frame."""
    types = {
        "s": "string",
        "i": "int",
        "f": "float",
        "b": "bool",
        "d": "date",
        "t": "datetime",
    }
    columns = [
        {"source": name, "name": name, "type": type_}
        | ({"format": "%Y-%m-%d"} if type_ in ("date", "datetime") else {})
        for name, type_ in types.items()
    ]
    return DatasetConfig.model_validate(
        {
            "name": "sample",
            "source": {"url": "https://example.org/sample.csv"},
            "columns": columns,
            "target": {"table": "sample"},
        }
    )


TYPED_SCHEMA = output_schema(typed_config())


class WriteParquetFilesTest(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.parent = Path(directory.name) / "processed" / "sample"
        self.first = self.parent / "first.parquet"
        self.second = self.parent / "second.parquet"

    def outputs(
        self, first: pl.DataFrame, second: pl.DataFrame
    ) -> list[ParquetOutput]:
        return [
            ParquetOutput(self.first, first, first.schema),
            ParquetOutput(self.second, second, second.schema),
        ]

    def write_previous_outputs(self) -> None:
        write_parquet_files(
            self.outputs(pl.DataFrame({"a": [1]}), pl.DataFrame({"b": [2]}))
        )

    def assert_previous_outputs_kept(self) -> None:
        self.assertEqual(pl.read_parquet(self.first).rows(), [(1,)])
        self.assertEqual(pl.read_parquet(self.second).rows(), [(2,)])
        self.assertEqual(
            sorted(self.parent.iterdir()), [self.first, self.second]
        )

    @unittest.skipUnless(os.name == "posix", "POSIX file modes")
    def test_files_follow_the_umask(self) -> None:
        self.addCleanup(os.umask, os.umask(0o022))

        self.write_previous_outputs()

        for path in [self.first, self.second]:
            self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o644)

    def test_writes_every_file(self) -> None:
        typed = typed_frame().collect()
        other = pl.DataFrame({"x": ["y"]})

        write_parquet_files(self.outputs(typed, other))

        self.assertTrue(pl.read_parquet(self.first).equals(typed))
        self.assertTrue(pl.read_parquet(self.second).equals(other))

    def test_uses_snappy_compression(self) -> None:
        write_parquet_files(
            self.outputs(typed_frame().collect(), pl.DataFrame({"x": [1]}))
        )

        for path in (self.first, self.second):
            metadata = pq.ParquetFile(path).metadata
            codecs = {
                metadata.row_group(0).column(column).compression
                for column in range(metadata.num_columns)
            }
            self.assertEqual(codecs, {"SNAPPY"}, path)

    def test_replaces_the_previous_outputs(self) -> None:
        self.write_previous_outputs()

        write_parquet_files(
            self.outputs(pl.DataFrame({"a": [3]}), pl.DataFrame({"b": [4]}))
        )

        self.assertEqual(pl.read_parquet(self.first).rows(), [(3,)])
        self.assertEqual(pl.read_parquet(self.second).rows(), [(4,)])
        self.assertEqual(
            sorted(self.parent.iterdir()), [self.first, self.second]
        )

    def test_failed_verification_keeps_every_previous_output(self) -> None:
        for failing in (0, 1):
            with self.subTest(failing=failing):
                self.write_previous_outputs()
                outputs = self.outputs(
                    pl.DataFrame({"a": [5]}), pl.DataFrame({"b": [6]})
                )
                bad = outputs[failing]
                outputs[failing] = ParquetOutput(
                    bad.destination, bad.frame, pl.Schema({"z": pl.Int64})
                )

                with self.assertRaises(LoadError) as context:
                    write_parquet_files(outputs)

                self.assertIn(
                    f"{bad.destination}: missing column 'z'",
                    str(context.exception),
                )
                self.assert_previous_outputs_kept()

    def test_failed_write_keeps_every_previous_output(self) -> None:
        self.write_previous_outputs()
        # Parquet has no Object type, so Polars fails during the write.
        unwritable = pl.DataFrame({"o": [object()]}, schema={"o": pl.Object})

        with self.assertRaises(LoadError) as context:
            write_parquet_files(
                self.outputs(pl.DataFrame({"a": [5]}), unwritable)
            )

        self.assertIn(
            f"{self.second}: cannot write Parquet", str(context.exception)
        )
        self.assert_previous_outputs_kept()

    def test_failed_rename_leaves_no_temporary_file(self) -> None:
        self.write_previous_outputs()
        # A non-empty directory cannot be replaced by a file.
        self.second.unlink()
        (self.second / "blocker").mkdir(parents=True)

        with self.assertRaises(LoadError) as context:
            write_parquet_files(
                self.outputs(
                    pl.DataFrame({"a": [3]}), pl.DataFrame({"b": [4]})
                )
            )

        self.assertIn(
            f"{self.second}: cannot write Parquet", str(context.exception)
        )
        self.assertFalse(list(self.parent.glob("*.part")))
        # The accepted limit: renames before the failed one stay done.
        self.assertEqual(pl.read_parquet(self.first).rows(), [(3,)])

    def test_failed_first_run_leaves_no_file(self) -> None:
        unwritable = pl.DataFrame({"o": [object()]}, schema={"o": pl.Object})

        with self.assertRaises(LoadError):
            write_parquet_files(
                self.outputs(pl.DataFrame({"a": [1]}), unwritable)
            )

        self.assertEqual(list(self.parent.iterdir()), [])

    def test_empty_frames_keep_their_schema(self) -> None:
        empty = typed_frame().head(0).collect()

        write_parquet_files(self.outputs(empty, empty))

        for path in (self.first, self.second):
            written = pl.read_parquet(path)
            self.assertEqual(written.height, 0)
            self.assertEqual(written.schema, TYPED_SCHEMA)


class VerifyParquetTest(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "x.parquet"

    def problems(self, lf: pl.LazyFrame, expected_rows: int = 2) -> list[str]:
        write_parquet(lf.collect(), self.path)
        with self.assertRaises(LoadError) as context:
            verify_parquet(self.path, TYPED_SCHEMA, expected_rows)
        prefix = f"{self.path}: "
        lines = str(context.exception).splitlines()
        self.assertTrue(all(line.startswith(prefix) for line in lines))
        return [line.removeprefix(prefix) for line in lines]

    def test_accepts_matching_file(self) -> None:
        write_parquet(typed_frame().collect(), self.path)

        verify_parquet(self.path, TYPED_SCHEMA, expected_rows=2)

    def test_accepts_empty_file(self) -> None:
        write_parquet(typed_frame().head(0).collect(), self.path)

        verify_parquet(self.path, TYPED_SCHEMA, expected_rows=0)

    def test_row_count_mismatch(self) -> None:
        self.assertEqual(
            self.problems(typed_frame(), expected_rows=3),
            ["2 rows written, expected 3"],
        )

    def test_wrong_dtype(self) -> None:
        lf = typed_frame().with_columns(pl.col("i").cast(pl.Int32))

        self.assertEqual(
            self.problems(lf), ["column 'i' is Int32, expected Int64"]
        )

    def test_missing_column(self) -> None:
        self.assertEqual(
            self.problems(typed_frame().drop("b")), ["missing column 'b'"]
        )

    def test_columns_out_of_order(self) -> None:
        lf = typed_frame().select("i", "s", "f", "b", "d", "t")

        self.assertEqual(
            self.problems(lf), ["columns are not in the expected order"]
        )

    def test_accepts_nested_columns(self) -> None:
        frame = pl.DataFrame(
            {"l": [["a"]], "r": [{"x": "1", "y": None}]},
            schema={
                "l": pl.List(pl.String),
                "r": pl.Struct({"x": pl.String, "y": pl.String}),
            },
        )
        write_parquet(frame, self.path)

        verify_parquet(self.path, frame.schema, expected_rows=1)

    def test_wrong_struct_field_dtype(self) -> None:
        frame = pl.DataFrame({"r": [{"x": 1}]})
        write_parquet(frame, self.path)
        expected = pl.Schema({"r": pl.Struct({"x": pl.String})})

        with self.assertRaises(LoadError) as context:
            verify_parquet(self.path, expected, expected_rows=1)

        self.assertIn("column 'r' is Struct", str(context.exception))

    def test_unexpected_column(self) -> None:
        lf = typed_frame().with_columns(pl.lit("x").alias("Extra"))

        self.assertEqual(self.problems(lf), ["unexpected column 'Extra'"])

    def test_reports_every_problem(self) -> None:
        lf = typed_frame().drop("b").with_columns(pl.col("i").cast(pl.Int32))

        self.assertEqual(
            self.problems(lf, expected_rows=5),
            [
                "column 'i' is Int32, expected Int64",
                "missing column 'b'",
                "2 rows written, expected 5",
            ],
        )

    def test_missing_file(self) -> None:
        with self.assertRaises(LoadError) as context:
            verify_parquet(self.path, TYPED_SCHEMA, 0)

        self.assertIn("cannot read Parquet", str(context.exception))

    def test_error_without_message_names_its_type(self) -> None:
        error = pl.exceptions.ComputeError("")
        with (
            mock.patch.object(pl, "read_parquet_schema", side_effect=error),
            self.assertRaises(LoadError) as context,
        ):
            verify_parquet(self.path, TYPED_SCHEMA, 0)

        self.assertEqual(
            str(context.exception),
            f"{self.path}: cannot read Parquet: ComputeError",
        )

    def test_corrupt_file(self) -> None:
        self.path.write_bytes(b"not a parquet file")

        with self.assertRaises(LoadError) as context:
            verify_parquet(self.path, TYPED_SCHEMA, 0)

        self.assertIn("cannot read Parquet", str(context.exception))


class FixtureParquetTest(unittest.TestCase):
    """Exit criterion: each fixture writes Parquet matching its config."""

    def test_fixtures_write_verified_parquet(self) -> None:
        for name, outcome in OUTCOMES.items():
            with self.subTest(dataset=name):
                config = fixture_config(name)
                source = config.source
                assert source.path is not None
                lf = scan_raw_csv(source.path, source)
                valid = transform(lf, config).valid.collect()
                with tempfile.TemporaryDirectory() as directory:
                    path = processed_parquet_path(Path(directory), name)

                    write_parquet(valid, path)

                    verify_parquet(path, output_schema(config), valid.height)
                    self.assertEqual(valid.height, outcome.rows_valid)


TABLE_ID = "project.dataset.sample"
# Messages name the table without its project.
TABLE_LABEL = "dataset.sample"


def target_config(
    partition_by: str | None = "d", cluster_by: tuple[str, ...] = ("s",)
) -> DatasetConfig:
    return DatasetConfig.model_validate(
        {
            "name": "sample",
            "source": {"url": "https://example.org/sample.csv"},
            "columns": [
                {"source": "s", "name": "s", "type": "string"},
                {
                    "source": "d",
                    "name": "d",
                    "type": "date",
                    "format": "%Y-%m-%d",
                    "nullable": False,
                },
            ],
            "target": {
                "table": "sample",
                "partition_by": partition_by,
                "cluster_by": list(cluster_by),
            },
        }
    )


def target_spec(
    partition_by: str | None = "d", cluster_by: tuple[str, ...] = ("s",)
) -> TableSpec:
    return table_spec(target_config(partition_by, cluster_by))


def fake_client() -> mock.MagicMock:
    return mock.create_autospec(bigquery.Client, instance=True)


def existing_table(
    field: str | None = "d",
    clustering: list[str] | None = None,
    partition_type: str = bigquery.TimePartitioningType.DAY,
) -> bigquery.Table:
    table = bigquery.Table(TABLE_ID)
    if field is not None:
        table.time_partitioning = bigquery.TimePartitioning(
            type_=partition_type, field=field
        )
    table.clustering_fields = ["s"] if clustering is None else clustering
    return table


class BigQueryTableIdTest(unittest.TestCase):
    def test_joins_project_dataset_and_table(self) -> None:
        self.assertEqual(
            bigquery_table_id("project", "dataset", "sample"), TABLE_ID
        )


class EnsureTableTest(unittest.TestCase):
    def setUp(self) -> None:
        self.client = fake_client()

    def created_table(self) -> bigquery.Table:
        self.client.create_table.assert_called_once()
        args, kwargs = self.client.create_table.call_args
        self.assertEqual(kwargs, {"exists_ok": True})
        return args[0]

    def test_creates_a_missing_table_from_the_config(self) -> None:
        self.client.get_table.side_effect = NotFound("missing")

        ensure_table(self.client, TABLE_ID, target_spec())

        table = self.created_table()
        self.assertEqual(table.reference.table_id, "sample")
        self.assertEqual(
            table.schema,
            [
                bigquery.SchemaField("s", "STRING", mode="NULLABLE"),
                bigquery.SchemaField("d", "DATE", mode="REQUIRED"),
            ],
        )
        partitioning = table.time_partitioning
        assert partitioning is not None
        self.assertEqual(partitioning.field, "d")
        self.assertEqual(partitioning.type_, bigquery.TimePartitioningType.DAY)
        self.assertEqual(table.clustering_fields, ["s"])

    def test_creates_an_unpartitioned_unclustered_table(self) -> None:
        self.client.get_table.side_effect = NotFound("missing")

        ensure_table(
            self.client,
            TABLE_ID,
            target_spec(partition_by=None, cluster_by=()),
        )

        table = self.created_table()
        self.assertIsNone(table.time_partitioning)
        self.assertIsNone(table.clustering_fields)

    def test_keeps_a_matching_table(self) -> None:
        self.client.get_table.return_value = existing_table()

        ensure_table(self.client, TABLE_ID, target_spec())

        self.client.create_table.assert_not_called()

    def test_returns_the_schema_of_an_existing_table(self) -> None:
        table = existing_table()
        table.schema = [bigquery.SchemaField("s", "STRING")]
        self.client.get_table.return_value = table

        schema = ensure_table(self.client, TABLE_ID, target_spec())

        self.assertEqual(schema, (bigquery.SchemaField("s", "STRING"),))

    def test_returns_no_schema_for_a_created_table(self) -> None:
        self.client.get_table.side_effect = NotFound("missing")

        self.assertIsNone(ensure_table(self.client, TABLE_ID, target_spec()))

    def test_rejects_a_table_with_another_layout(self) -> None:
        cases = {
            "other partition field": (
                existing_table(field="other"),
                "partitioned by other, config says d",
            ),
            "not partitioned": (
                existing_table(field=None),
                "partitioned by nothing, config says d",
            ),
            "monthly partitions": (
                existing_table(partition_type="MONTH"),
                "partitioned by d (MONTH), config says d",
            ),
            "other clustering": (
                existing_table(clustering=["d"]),
                "clustered by ['d'], config says ['s']",
            ),
            "not clustered": (
                existing_table(clustering=[]),
                "clustered by nothing, config says ['s']",
            ),
        }
        for label, (table, problem) in cases.items():
            with self.subTest(label):
                self.client.get_table.return_value = table

                with self.assertRaises(LoadError) as context:
                    ensure_table(self.client, TABLE_ID, target_spec())

                self.assertEqual(
                    str(context.exception).splitlines(),
                    [
                        f"{TABLE_LABEL}: {problem}",
                        f"{TABLE_LABEL}: delete the table to recreate it",
                    ],
                )
                self.client.create_table.assert_not_called()

    def test_rejected_spec_rejects_a_partitioned_clustered_table(
        self,
    ) -> None:
        self.client.get_table.return_value = existing_table()

        with self.assertRaises(LoadError) as context:
            ensure_table(
                self.client, TABLE_ID, rejected_table_spec(target_config())
            )

        self.assertEqual(
            str(context.exception).splitlines(),
            [
                f"{TABLE_LABEL}: partitioned by d, config says nothing",
                f"{TABLE_LABEL}: clustered by ['s'], config says nothing",
                f"{TABLE_LABEL}: delete the table to recreate it",
            ],
        )

    def test_ingestion_time_partitioning_is_a_mismatch(self) -> None:
        table = bigquery.Table(TABLE_ID)
        table.time_partitioning = bigquery.TimePartitioning()
        table.clustering_fields = ["s"]
        self.client.get_table.return_value = table

        with self.assertRaises(LoadError) as context:
            ensure_table(self.client, TABLE_ID, target_spec())

        self.assertIn("partitioned by _PARTITIONTIME", str(context.exception))

    def test_api_errors_become_load_errors(self) -> None:
        self.client.get_table.side_effect = Forbidden("access denied")

        with self.assertRaises(LoadError) as context:
            ensure_table(self.client, TABLE_ID, target_spec())

        self.assertEqual(
            str(context.exception),
            f"{TABLE_LABEL}: BigQuery error: 403 access denied",
        )

    def test_auth_and_network_errors_become_load_errors(self) -> None:
        for error in (
            RefreshError("token expired"),
            requests.ConnectionError("connection reset"),
        ):
            with self.subTest(error=type(error).__name__):
                self.client.get_table.side_effect = error

                with self.assertRaises(LoadError) as context:
                    ensure_table(self.client, TABLE_ID, target_spec())

                self.assertEqual(
                    str(context.exception),
                    f"{TABLE_LABEL}: cannot reach BigQuery: {error}",
                )

    def test_api_error_details_are_listed(self) -> None:
        details = [
            {"reason": "invalid", "message": f"cause {n}"} for n in range(5)
        ]
        self.client.get_table.side_effect = Forbidden(
            "access denied", errors=[*details, "not a dict"]
        )

        with self.assertRaises(LoadError) as context:
            ensure_table(self.client, TABLE_ID, target_spec())

        self.assertEqual(
            str(context.exception).splitlines(),
            [
                f"{TABLE_LABEL}: BigQuery error: 403 access denied",
                f"{TABLE_LABEL}:   cause 0",
                f"{TABLE_LABEL}:   cause 1",
                f"{TABLE_LABEL}:   cause 2",
            ],
        )


class LoadParquetTest(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "sample.parquet"
        self.path.write_bytes(b"parquet bytes")
        self.client = fake_client()
        self.job = mock.create_autospec(bigquery.LoadJob, instance=True)
        self.client.load_table_from_file.return_value = self.job

    def job_config(self) -> bigquery.LoadJobConfig:
        self.client.load_table_from_file.assert_called_once()
        _, kwargs = self.client.load_table_from_file.call_args
        return kwargs["job_config"]

    def test_sends_the_file_to_the_table(self) -> None:
        sent = []

        def record(
            file: IO[bytes], table_id: str, job_config: object
        ) -> bigquery.LoadJob:
            # The file is closed once load_parquet returns.
            sent.append((file.read(), table_id))
            return self.job

        self.client.load_table_from_file.side_effect = record

        load_parquet(self.client, self.path, TABLE_ID, target_spec())

        self.assertEqual(sent, [(b"parquet bytes", TABLE_ID)])

    def test_job_uses_explicit_schema_and_truncate(self) -> None:
        load_parquet(self.client, self.path, TABLE_ID, target_spec())

        job_config = self.job_config()
        self.assertEqual(
            job_config.source_format, bigquery.SourceFormat.PARQUET
        )
        self.assertFalse(job_config.autodetect)
        self.assertEqual(
            job_config.write_disposition,
            bigquery.WriteDisposition.WRITE_TRUNCATE,
        )
        self.assertEqual(
            job_config.schema,
            [
                bigquery.SchemaField("s", "STRING", mode="NULLABLE"),
                bigquery.SchemaField("d", "DATE", mode="REQUIRED"),
            ],
        )

    def test_job_reads_parquet_lists_as_repeated_fields(self) -> None:
        for spec in (target_spec(), rejected_table_spec(target_config())):
            with self.subTest(schema=[field.name for field in spec.schema]):
                self.client.load_table_from_file.reset_mock()

                load_parquet(self.client, self.path, TABLE_ID, spec)

                options = self.job_config().parquet_options
                assert options is not None
                self.assertTrue(options.enable_list_inference)

    def test_job_repeats_partitioning_and_clustering(self) -> None:
        load_parquet(self.client, self.path, TABLE_ID, target_spec())

        job_config = self.job_config()
        partitioning = job_config.time_partitioning
        assert partitioning is not None
        self.assertEqual(partitioning.field, "d")
        self.assertEqual(job_config.clustering_fields, ["s"])

    def test_job_without_partitioning_or_clustering(self) -> None:
        spec = target_spec(partition_by=None, cluster_by=())

        load_parquet(self.client, self.path, TABLE_ID, spec)

        job_config = self.job_config()
        self.assertIsNone(job_config.time_partitioning)
        self.assertIsNone(job_config.clustering_fields)

    def test_waits_for_the_job(self) -> None:
        load_parquet(self.client, self.path, TABLE_ID, target_spec())

        self.job.result.assert_called_once_with()

    def test_failed_job_raises_load_error(self) -> None:
        self.job.result.side_effect = BadRequest("Error while reading data")

        with self.assertRaises(LoadError) as context:
            load_parquet(self.client, self.path, TABLE_ID, target_spec())

        self.assertEqual(
            str(context.exception),
            f"{TABLE_LABEL}: BigQuery error: 400 Error while reading data",
        )

    def test_missing_file_raises_load_error(self) -> None:
        self.path.unlink()

        with self.assertRaises(LoadError) as context:
            load_parquet(self.client, self.path, TABLE_ID, target_spec())

        self.assertIn("cannot read file", str(context.exception))
        self.client.load_table_from_file.assert_not_called()


class LoadParquetPartitionsTest(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "sample.parquet"
        # Out of day order, so the test also shows the jobs are sorted.
        self.frame = pl.DataFrame(
            {
                "s": ["b1", "a1", "b2", "c1"],
                "d": [
                    date(2026, 1, 2),
                    date(2026, 1, 1),
                    date(2026, 1, 2),
                    date(2026, 1, 3),
                ],
            }
        )
        self.frame.write_parquet(self.path)
        self.client = fake_client()
        self.sent: list[tuple[str, pl.DataFrame]] = []
        self.failing: set[str] = set()
        self.client.load_table_from_file.side_effect = self.record

    def record(
        self, file: IO[bytes], table_id: str, job_config: object
    ) -> bigquery.LoadJob:
        frame = pl.read_parquet(file)
        self.sent.append((table_id, frame))
        job = mock.create_autospec(bigquery.LoadJob, instance=True)
        job.output_rows = frame.height
        if table_id in self.failing:
            job.result.side_effect = BadRequest("Error while reading data")
        return job

    def load(self, spec: TableSpec | None = None) -> dict[str, int]:
        return load_parquet_partitions(
            self.client, self.path, TABLE_ID, spec or target_spec()
        )

    def test_replaces_each_day_with_its_own_rows(self) -> None:
        partitions = self.load()

        self.assertEqual(
            list(partitions.items()),
            [("20260101", 1), ("20260102", 2), ("20260103", 1)],
        )
        self.assertEqual(
            [
                (table_id, frame["s"].to_list())
                for table_id, frame in self.sent
            ],
            [
                (f"{TABLE_ID}$20260101", ["a1"]),
                (f"{TABLE_ID}$20260102", ["b1", "b2"]),
                (f"{TABLE_ID}$20260103", ["c1"]),
            ],
        )
        self.assertEqual(self.sent[0][1].schema, self.frame.schema)

    def test_skip_first_leaves_the_earliest_day_alone(self) -> None:
        partitions = load_parquet_partitions(
            self.client, self.path, TABLE_ID, target_spec(), skip_first=True
        )

        self.assertEqual(partitions, {"20260102": 2, "20260103": 1})
        self.assertEqual(
            [table_id for table_id, _ in self.sent],
            [f"{TABLE_ID}$20260102", f"{TABLE_ID}$20260103"],
        )

    def test_skip_first_with_one_day_or_none_loads_nothing(self) -> None:
        for rows in [1, 0]:
            with self.subTest(rows=rows):
                self.frame.head(rows).write_parquet(self.path)

                partitions = load_parquet_partitions(
                    self.client,
                    self.path,
                    TABLE_ID,
                    target_spec(),
                    skip_first=True,
                )

                self.assertEqual(partitions, {})
                self.assertEqual(self.sent, [])

    def test_groups_a_datetime_column_by_day(self) -> None:
        pl.DataFrame(
            {
                "s": ["a", "b", "c"],
                "t": [
                    datetime(2026, 1, 1, 0, 0, 0),
                    datetime(2026, 1, 1, 23, 59, 59),
                    datetime(2026, 1, 2, 0, 0, 0),
                ],
            }
        ).write_parquet(self.path)
        spec = TableSpec(
            schema=(
                bigquery.SchemaField("s", "STRING"),
                bigquery.SchemaField("t", "DATETIME", mode="REQUIRED"),
            ),
            partition_by="t",
            cluster_by=(),
        )

        partitions = self.load(spec)

        self.assertEqual(partitions, {"20260101": 2, "20260102": 1})
        self.assertEqual([frame.height for _, frame in self.sent], [2, 1])

    def test_jobs_truncate_the_partition_with_an_explicit_schema(
        self,
    ) -> None:
        self.load()

        for _, kwargs in self.client.load_table_from_file.call_args_list:
            job_config = kwargs["job_config"]
            self.assertEqual(
                job_config.source_format, bigquery.SourceFormat.PARQUET
            )
            self.assertFalse(job_config.autodetect)
            self.assertEqual(
                job_config.write_disposition,
                bigquery.WriteDisposition.WRITE_TRUNCATE,
            )
            self.assertEqual(job_config.schema, list(target_spec().schema))
            # The schema check before the load already refused anything
            # beyond an additive change.
            self.assertEqual(
                job_config.schema_update_options,
                [
                    bigquery.SchemaUpdateOption.ALLOW_FIELD_ADDITION,
                    bigquery.SchemaUpdateOption.ALLOW_FIELD_RELAXATION,
                ],
            )
            partitioning = job_config.time_partitioning
            assert partitioning is not None
            self.assertEqual(partitioning.field, "d")
            self.assertEqual(job_config.clustering_fields, ["s"])
            options = job_config.parquet_options
            assert options is not None
            self.assertTrue(options.enable_list_inference)

    def test_empty_file_replaces_no_partition(self) -> None:
        self.frame.clear().write_parquet(self.path)

        self.assertEqual(self.load(), {})
        self.client.load_table_from_file.assert_not_called()

    def test_failed_job_lists_the_replaced_and_remaining_days(self) -> None:
        self.failing.add(f"{TABLE_ID}$20260102")

        with self.assertRaises(LoadError) as context:
            self.load()

        self.assertEqual(
            str(context.exception).splitlines(),
            [
                f"{TABLE_LABEL}$20260102: BigQuery error: 400 Error while "
                "reading data",
                f"{TABLE_LABEL}: partitions replaced: 20260101; not "
                "replaced: 20260102, 20260103; rerun to replace them all",
            ],
        )
        self.assertEqual(len(self.sent), 2)

    def test_failed_first_job_replaced_nothing(self) -> None:
        self.failing.add(f"{TABLE_ID}$20260101")

        with self.assertRaises(LoadError) as context:
            self.load()

        self.assertIn(
            "partitions replaced: none; not replaced: 20260101, 20260102, "
            "20260103",
            str(context.exception),
        )

    def test_row_count_mismatch_fails(self) -> None:
        job = mock.create_autospec(bigquery.LoadJob, instance=True)
        job.output_rows = 0
        self.client.load_table_from_file.side_effect = None
        self.client.load_table_from_file.return_value = job

        with self.assertRaises(LoadError) as context:
            self.load()

        self.assertEqual(
            str(context.exception).splitlines(),
            [
                f"{TABLE_LABEL}$20260101: 0 rows loaded, expected 1",
                f"{TABLE_LABEL}: partitions replaced: none; not replaced: "
                "20260101, 20260102, 20260103; rerun to replace them all",
            ],
        )

    def test_days_outside_the_partition_range_fail_before_any_job(
        self,
    ) -> None:
        pl.DataFrame(
            {
                "s": ["old", "ok", "late"],
                "d": [
                    date(1959, 12, 31),
                    date(1960, 1, 1),
                    date(2160, 1, 1),
                ],
            }
        ).write_parquet(self.path)

        with self.assertRaises(LoadError) as context:
            self.load()

        self.assertEqual(
            str(context.exception),
            f"{TABLE_LABEL}: d has days outside 1960-01-01..2159-12-31, "
            "which BigQuery cannot partition by day: 19591231, 21600101",
        )
        self.client.load_table_from_file.assert_not_called()

    def test_unreadable_file_sends_nothing(self) -> None:
        self.path.write_bytes(b"not parquet")

        with self.assertRaises(LoadError) as context:
            self.load()

        self.assertIn(
            f"{self.path}: cannot read Parquet", str(context.exception)
        )
        self.client.load_table_from_file.assert_not_called()


class ParquetRowCountTest(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "x.parquet"

    def test_counts_rows(self) -> None:
        write_parquet(typed_frame().collect(), self.path)

        self.assertEqual(parquet_row_count(self.path), 2)

    def test_empty_file(self) -> None:
        write_parquet(typed_frame().head(0).collect(), self.path)

        self.assertEqual(parquet_row_count(self.path), 0)

    def test_unreadable_file(self) -> None:
        with self.assertRaises(LoadError) as context:
            parquet_row_count(self.path)

        self.assertIn("cannot read Parquet", str(context.exception))


class VerifyTableRowsTest(unittest.TestCase):
    def setUp(self) -> None:
        self.client = fake_client()

    def with_rows(self, rows: int | None, partitioned: bool = False) -> None:
        table = mock.create_autospec(bigquery.Table, instance=True)
        table.num_rows = rows
        table.time_partitioning = (
            bigquery.TimePartitioning(field="d") if partitioned else None
        )
        self.client.get_table.return_value = table

    def test_accepts_matching_count(self) -> None:
        self.with_rows(4)

        verify_table_rows(self.client, TABLE_ID, 4)

        self.client.get_table.assert_called_once_with(TABLE_ID)

    def test_accepts_empty_table_for_empty_file(self) -> None:
        self.with_rows(0)

        verify_table_rows(self.client, TABLE_ID, 0)

    def test_rejects_a_different_count(self) -> None:
        self.with_rows(3)

        with self.assertRaises(LoadError) as context:
            verify_table_rows(self.client, TABLE_ID, 4)

        self.assertEqual(
            str(context.exception), f"{TABLE_LABEL}: 3 rows loaded, expected 4"
        )

    def test_partitioned_table_mentions_partition_expiration(self) -> None:
        self.with_rows(0, partitioned=True)

        with self.assertRaises(LoadError) as context:
            verify_table_rows(self.client, TABLE_ID, 4)

        self.assertEqual(
            str(context.exception),
            f"{TABLE_LABEL}: 0 rows loaded, expected 4; rows in partitions "
            "older than the partition expiration are dropped (60 days in "
            "the BigQuery sandbox)",
        )

    def test_rejects_an_unknown_count(self) -> None:
        self.with_rows(None)

        with self.assertRaises(LoadError) as context:
            verify_table_rows(self.client, TABLE_ID, 4)

        self.assertEqual(
            str(context.exception),
            f"{TABLE_LABEL}: None rows loaded, expected 4",
        )

    def test_api_errors_become_load_errors(self) -> None:
        self.client.get_table.side_effect = NotFound("no such table")

        with self.assertRaises(LoadError) as context:
            verify_table_rows(self.client, TABLE_ID, 4)

        self.assertEqual(
            str(context.exception),
            f"{TABLE_LABEL}: BigQuery error: 404 no such table",
        )


class VerifyPartitionRowsTest(unittest.TestCase):
    def setUp(self) -> None:
        self.client = fake_client()
        self.rows: dict[str, int | None] = {}

        def get_table(table_id: str) -> bigquery.Table:
            table = mock.create_autospec(bigquery.Table, instance=True)
            table.num_rows = self.rows[table_id.rpartition("$")[2]]
            return table

        self.client.get_table.side_effect = get_table

    def test_accepts_matching_counts(self) -> None:
        self.rows = {"20260101": 1, "20260102": 2}

        verify_partition_rows(
            self.client, TABLE_ID, {"20260101": 1, "20260102": 2}
        )

        self.assertEqual(
            [args[0] for args, _ in self.client.get_table.call_args_list],
            [f"{TABLE_ID}$20260101", f"{TABLE_ID}$20260102"],
        )

    def test_no_partition_reads_nothing(self) -> None:
        verify_partition_rows(self.client, TABLE_ID, {})

        self.client.get_table.assert_not_called()

    def test_lists_every_partition_that_differs(self) -> None:
        # A job reports the rows it wrote, even into an expired day that
        # BigQuery then drops.
        self.rows = {"20260101": 0, "20260102": 2, "20260103": None}

        with self.assertRaises(LoadError) as context:
            verify_partition_rows(
                self.client,
                TABLE_ID,
                {"20260101": 1, "20260102": 2, "20260103": 4},
            )

        self.assertEqual(
            str(context.exception).splitlines(),
            [
                f"{TABLE_LABEL}$20260101: 0 rows loaded, expected 1",
                f"{TABLE_LABEL}$20260103: None rows loaded, expected 4",
                f"{TABLE_LABEL}: rows in partitions older than the partition "
                "expiration are dropped (60 days in the BigQuery sandbox)",
            ],
        )

    def test_api_errors_become_load_errors(self) -> None:
        self.client.get_table.side_effect = NotFound("no such table")

        with self.assertRaises(LoadError) as context:
            verify_partition_rows(self.client, TABLE_ID, {"20260101": 1})

        self.assertEqual(
            str(context.exception),
            f"{TABLE_LABEL}$20260101: BigQuery error: 404 no such table",
        )


class AppendRowsTest(unittest.TestCase):
    ROWS = [{"s": "a", "d": "2026-11-20"}, {"s": "b", "d": "2026-11-21"}]

    def setUp(self) -> None:
        self.client = fake_client()
        self.job = mock.create_autospec(bigquery.LoadJob, instance=True)
        self.job.output_rows = len(self.ROWS)
        self.client.load_table_from_json.return_value = self.job

    def test_appends_with_a_json_load_job_and_explicit_schema(self) -> None:
        append_rows(self.client, TABLE_ID, target_spec(), self.ROWS)

        self.client.load_table_from_json.assert_called_once()
        (rows, table_id), kwargs = self.client.load_table_from_json.call_args
        self.assertEqual((rows, table_id), (self.ROWS, TABLE_ID))
        job_config = kwargs["job_config"]
        self.assertEqual(
            job_config.source_format,
            bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        )
        self.assertFalse(job_config.autodetect)
        self.assertEqual(
            job_config.write_disposition,
            bigquery.WriteDisposition.WRITE_APPEND,
        )
        self.assertEqual(job_config.schema, list(target_spec().schema))
        # A table made by an older version gains the new fields.
        self.assertEqual(
            job_config.schema_update_options,
            [bigquery.SchemaUpdateOption.ALLOW_FIELD_ADDITION],
        )
        self.job.result.assert_called_once_with()

    def test_row_count_mismatch_fails(self) -> None:
        self.job.output_rows = 1

        with self.assertRaisesRegex(
            LoadError, f"^{TABLE_LABEL}: 1 rows appended, expected 2$"
        ):
            append_rows(self.client, TABLE_ID, target_spec(), self.ROWS)

    def test_failed_job_is_a_load_error(self) -> None:
        self.job.result.side_effect = BadRequest("bad row")

        with self.assertRaisesRegex(LoadError, "bad row"):
            append_rows(self.client, TABLE_ID, target_spec(), self.ROWS)


class ErrorsNeverNameTheProjectTest(unittest.TestCase):
    """Load errors are logged, and the project id is a setting."""

    PROJECT = "secret-project-4f1c"
    TABLE = f"{PROJECT}.dataset.sample"

    def setUp(self) -> None:
        self.client = fake_client()

    def assert_hides_the_project(self, error: LoadError) -> None:
        message = str(error)
        self.assertNotIn(self.PROJECT, message)
        self.assertTrue(message.startswith("dataset.sample: "), message)

    def failure(self, call: Callable[[], object]) -> LoadError:
        with self.assertRaises(LoadError) as context:
            call()
        return context.exception

    def test_api_error_text_is_scrubbed(self) -> None:
        self.client.get_table.side_effect = Forbidden(
            f"GET https://bigquery.googleapis.com/bigquery/v2/projects/"
            f"{self.PROJECT}/datasets/dataset/tables/sample: denied"
        )

        error = self.failure(
            lambda: verify_table_rows(self.client, self.TABLE, 1)
        )

        self.assert_hides_the_project(error)
        self.assertIn("projects/<project>/datasets", str(error))

    def test_label_keeps_a_dataset_named_like_the_project(self) -> None:
        table = "etlproj.etlproj_data.sample"
        self.client.get_table.side_effect = Forbidden(
            "projects/etlproj: denied"
        )

        error = self.failure(lambda: verify_table_rows(self.client, table, 1))

        self.assertEqual(
            str(error),
            "etlproj_data.sample: BigQuery error: "
            "403 projects/<project>: denied",
        )

    def test_label_of_a_legacy_project_with_a_domain(self) -> None:
        self.assertEqual(
            table_label("example.com:proj.dataset.sample"), "dataset.sample"
        )

    def test_network_error(self) -> None:
        self.client.get_table.side_effect = requests.ConnectionError(
            f"cannot connect for {self.PROJECT}"
        )

        self.assert_hides_the_project(
            self.failure(lambda: verify_table_rows(self.client, self.TABLE, 1))
        )

    def test_row_count_mismatch(self) -> None:
        table = mock.create_autospec(bigquery.Table, instance=True)
        table.num_rows = 2
        table.time_partitioning = None
        self.client.get_table.return_value = table

        self.assert_hides_the_project(
            self.failure(lambda: verify_table_rows(self.client, self.TABLE, 1))
        )

    def test_layout_mismatch(self) -> None:
        self.client.get_table.return_value = existing_table(field=None)

        self.assert_hides_the_project(
            self.failure(
                lambda: ensure_table(self.client, self.TABLE, target_spec())
            )
        )

    def test_append_count_mismatch(self) -> None:
        job = mock.create_autospec(bigquery.LoadJob, instance=True)
        job.output_rows = 0
        self.client.load_table_from_json.return_value = job

        self.assert_hides_the_project(
            self.failure(
                lambda: append_rows(
                    self.client, self.TABLE, target_spec(), [{"s": "a"}]
                )
            )
        )


if __name__ == "__main__":
    unittest.main()
