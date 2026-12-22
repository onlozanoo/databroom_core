"""What an interface built on Core reads from a Broom (1.0): how its file was read, the data before any step, and the
named datasets it registered. Only public names are used here (docs/public-api.md)."""

import pandas as pd
import polars as pl
import pytest

from databroom import Broom
from databroom.core import execution
from databroom.core.execution import register_datasets, run_steps
from databroom.core.file_io import LoadReport
from databroom.core.registry import OperationError
from databroom.core.snapshots import write_snapshot

ORDERS = pd.DataFrame({"order": [1, 2, 3, 4], "client": [10, 20, 10, 30], "amount": [5.0, 7.5, None, 2.0]})
CLIENTS = pd.DataFrame({"client": [10, 20, 30], "name": ["Ana", "Luis", None]})
JOIN = [{"function": "join", "args": [], "kwargs": {"other": "clients", "on": ["client"], "validate": "m:1"}}]


def _orders(engine):
    return pl.from_pandas(ORDERS) if engine == "polars" else ORDERS.copy()


@pytest.fixture
def orders_csv(tmp_path):
    path = tmp_path / "orders.csv"
    ORDERS.to_csv(path, index=False)
    return path


class TestLoadReport:
    def test_a_file_tells_how_it_was_read(self, orders_csv):
        broom = Broom.from_file(str(orders_csv), engine="polars")
        assert isinstance(broom.load_report, LoadReport)
        report = broom.load_report
        assert (report.engine, report.file_type, report.separator) == ("polars", "csv", ",")

    def test_a_dataframe_has_none(self):
        assert Broom(ORDERS.copy()).load_report is None

    def test_it_is_read_only_and_kept_by_an_earlier_state(self, orders_csv):
        broom = Broom.from_file(str(orders_csv)).filter_rows(where="amount > 4")
        with pytest.raises(AttributeError):
            broom.load_report = None
        assert broom.at(0).load_report is broom.load_report


class TestOriginalShape:
    @pytest.mark.parametrize("engine", ["pandas", "polars"])
    def test_the_data_before_any_step(self, engine):
        broom = Broom(_orders(engine)).filter_rows(where="amount > 4").select_columns(["order"])
        assert broom.get_df().shape == (2, 1)
        assert broom.original_shape == (4, 3)
        assert broom.at(1).original_shape == (4, 3)

    def test_a_file_read_in_part(self, tmp_path):
        path = tmp_path / "big.csv"
        pd.DataFrame({"n": range(100)}).to_csv(path, index=False)
        assert Broom.from_file(str(path), nrows=10).original_shape == (10, 1)


class TestDatasetSources:
    def test_sources_as_a_pipeline_writes_them(self, tmp_path):
        snap = write_snapshot(CLIENTS, str(tmp_path / "clients.parquet"))
        broom = run_steps(Broom(ORDERS.copy()), JOIN, datasets={"clients": snap})
        broom.add_dataset("extra", CLIENTS.copy())
        assert broom.dataset_sources() == {"clients": snap.source(), "extra": {}}

    def test_results_of_steps_are_left_out(self):
        broom = Broom(ORDERS.copy()).value_counts(["client"], output="freq")
        assert "freq" in broom.datasets
        assert broom.dataset_sources() == {}

    def test_a_copy(self, tmp_path):
        snap = write_snapshot(CLIENTS, str(tmp_path / "clients.parquet"))
        broom = register_datasets(Broom(ORDERS.copy()), {"clients": snap.source()})
        broom.dataset_sources()["clients"]["read_options"]["sep"] = ";"
        assert broom.dataset_sources()["clients"]["read_options"] == {}


class TestRemoveDataset:
    def test_a_source_is_forgotten(self):
        broom = register_datasets(Broom(ORDERS.copy()), {"clients": CLIENTS.copy()})
        assert broom.remove_dataset("clients") is broom
        assert "clients" not in broom.datasets and broom.dataset_sources() == {}
        with pytest.raises(OperationError, match="clients"):
            broom.join(other="clients", on=["client"])

    def test_one_that_is_not_there_changes_nothing(self):
        broom = register_datasets(Broom(ORDERS.copy()), {"clients": CLIENTS.copy()})
        broom.remove_dataset("nobody")
        assert list(broom.datasets) == ["clients"]

    def test_a_result_of_a_step_stays(self):
        broom = Broom(ORDERS.copy()).value_counts(["client"], output="freq")
        with pytest.raises(OperationError, match="result of a step"):
            broom.remove_dataset("freq")
        assert "freq" in broom.datasets


def test_register_datasets_is_public():
    assert "register_datasets" in execution.__all__
