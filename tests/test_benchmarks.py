"""benchmarks/run.py works: its data, every case with both engines, the memory reading and the tables.

The measurements themselves are in docs/benchmarks.md; here everything runs in this process on a few hundred rows.
"""

import importlib.util
from pathlib import Path

import pytest

RUN = Path(__file__).resolve().parents[1] / "benchmarks" / "run.py"


@pytest.fixture(scope="module")
def bench():
    spec = importlib.util.spec_from_file_location("benchmarks_run", RUN)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_the_data_is_the_same_every_time(bench):
    data = bench.make_data(1000)
    assert data.equals(bench.make_data(1000))
    assert data.columns == ["Order ID", "Customer", "City", "Amount", "Qty", "Order Date", "Paid"]
    assert 0 < data["Amount"].null_count() < 200


def test_every_case_runs_with_both_engines(bench, tmp_path):
    paths = bench.data_files(300, tmp_path, ["csv", "parquet", "excel"])
    assert sorted(paths) == ["csv", "excel", "parquet"]
    left = {}
    for engine in ("pandas", "polars"):
        for path in paths.values():
            result = bench.measure("read", engine, str(path), repeat=2)
            assert result["rows_read"] == 300 and result["engine_used"] == engine, path.name
            assert result["runs"] == 2 and result["seconds"] <= result["median_seconds"]
        result = bench.measure("pipeline", engine, str(paths["parquet"]))
        assert result["groups"] == 4  # the eight ways of writing four cities, cleaned
        left[engine] = result["rows_left"]
    assert left["pandas"] == left["polars"] < 300


def test_excel_is_not_written_past_its_rows(bench, tmp_path, monkeypatch):
    monkeypatch.setattr(bench, "EXCEL_MAX_ROWS", 100)
    assert sorted(bench.data_files(200, tmp_path, ["excel", "parquet"])) == ["parquet"]


def test_memory_is_measured(bench):
    current, peak = bench.memory_mb()
    held = bytearray(64 * 2**20)
    after, peak_after = bench.memory_mb()
    assert 0 < current <= peak and after - current > 50 and peak_after >= after
    del held


def test_a_measurement_too_big_for_the_memory_is_skipped(bench):
    earlier = [{"rows": 1000, "case": "read", "format": "csv", "engine": "pandas", "start_mb": 100, "peak_mb": 200},
               {"rows": 10, "case": "read", "format": "csv", "engine": "pandas", "start_mb": 100, "peak_mb": 900}]
    assert bench.estimate_mb(earlier, "read", "csv", "pandas", 10_000) == 1100  # from the most rows measured
    assert bench.estimate_mb(earlier, "read", "csv", "polars", 10_000) is None
    assert bench._too_big(earlier, "read", "csv", "pandas", 10_000, 0.5).startswith("would need about 1.1 GB")
    assert bench._too_big(earlier, "read", "csv", "pandas", 10_000, 2) is None
    assert bench._too_big(earlier, "read", "csv", "polars", 10_000, 0.5) is None  # nothing to estimate from


def test_the_tables(bench):
    machine = {"date": "2026-12-21 13:00", "system": "Linux 6", "processor": "CPU", "cpus": 8, "ram_gb": 16,
               "python": "3.12", "pandas": "2", "polars": "1", "pyarrow": "20", "databroom": "1.0.0"}
    measurements = [{"rows": 1000, "case": "read", "format": "csv", "engine": "pandas", "engine_used": "pandas",
                     "seconds": 0.1, "memory_mb": 10.4},
                    {"rows": 9000, "case": "read", "format": "csv", "engine": "pandas", "engine_used": "pandas",
                     "seconds": 2.345, "memory_mb": 10},
                    {"rows": 1000, "case": "read", "format": "csv", "engine": "polars", "engine_used": "pandas",
                     "seconds": 0.05, "memory_mb": 5},
                    {"rows": 1000, "case": "pipeline", "format": "parquet", "engine": "pandas", "error": "x"},
                    {"rows": 1000, "case": "pipeline", "format": "parquet", "engine": "polars", "skipped": "y"}]
    files = [{"rows": 1000, "format": "csv", "size_mb": 0.1}, {"rows": 1000, "format": "parquet", "size_mb": 0.0}]
    text = bench.markdown({"machine": machine, "repeat": 3, "files": files, "measurements": measurements})
    assert "Best of 3 runs." in text
    assert "| 1,000 | 102 KB | 100 ms | 50 ms (pandas) | 10 MB | 5 MB |" in text  # polars fell back to pandas
    assert "| 1,000 | 0 KB | failed | skipped | - | - |" in text
    assert "| 9,000 | - | 2.35 s | - | 10 MB | - |" in text
    assert "Reading a Parquet file" not in text


def test_the_workflows_are_measured_with_both_engines(tmp_path):
    """benchmarks/workflows.py: what each case computes is what the cache leaves to compute."""
    spec = importlib.util.spec_from_file_location("benchmarks_workflows", RUN.with_name("workflows.py"))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    results = [item for engine in ("pandas", "polars") for item in module.benchmark(2000, engine, 1, tmp_path)]
    for engine in ("pandas", "polars"):
        computed = {item["case"]: set(item["computed"]) for item in results if item["engine"] == engine}
        after = {"joined", "by_segment", "checked"}
        steps = {name: nodes - {"out_totals", "out_checked"} for name, nodes in computed.items()}
        assert steps["branches, nothing changed"] == set()
        assert steps["branches, the last step changed"] == {"by_segment"}
        assert steps["branches, a step of the loans changed"] == {"large"} | after  # not the clients
        assert steps["branches, full"] == {"loans", "clients", "unique", "known", "large"} | after
    assert "| 2,000 | linear, full |" in module.table(results)
