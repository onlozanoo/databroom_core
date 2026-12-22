"""Benchmarks of Databroom with pandas and with polars (docs/benchmarks.md).

    python benchmarks/run.py                          # 100k, 1M and 5M rows; writes benchmarks/results/<name>.json
    python benchmarks/run.py --rows 100000 --repeat 1 # only some sizes, one run of each measurement
    python benchmarks/run.py --markdown benchmarks/results/<name>.json   # the tables of docs/benchmarks.md

What is measured, with each engine (``engine="pandas"`` and ``engine="polars"``):

- reading a CSV, a Parquet and an Excel file with ``file_io.read_file`` (Excel holds at most 1,048,576 rows, so it is
  measured up to 1M rows);
- a typical pipeline on the data read from Parquet, run by ``Broom`` (the history and its states included): column
  names, text cleaning, missing values, a filter, a derived column, duplicates, a sort and an aggregation stored as a
  dataset.

Each measurement runs in a new Python process, one after the other, so its peak memory is its own and the machine runs
one at a time. The time is the best of ``--repeat`` runs; the memory is the peak of the process minus its memory just
before the measured work (after the imports, and for the pipeline after reading the data). The data is made up, the same
for every run (``data/``, kept between runs).

A measurement that would need more memory than ``--memory-limit-gb`` (by default 70% of the memory free when it is
about to start) is skipped and marked so: the need is estimated from the same measurement on fewer rows.
"""

import argparse
import datetime as dt
import gc
import json
import os
import platform
import statistics
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

HERE = Path(__file__).resolve().parent
EXCEL_MAX_ROWS = 1_048_575  # rows of data under the header
SIZES = [100_000, 1_000_000, 5_000_000]
FORMATS = ["csv", "parquet", "excel"]
EXTENSIONS = {"excel": "xlsx"}  # the other formats are their own extension
ENGINES = ["pandas", "polars"]
CITIES = [" Madrid", "madrid ", "MADRID", "Sevilla", " sevilla ", "Valencia", "Bilbao ", "bilbao"]

PIPELINE = [
    ("standardize_column_names", {}),
    ("transform_text", {"columns": ["city", "customer"], "steps": ["strip", "lower"]}),
    ("handle_missing", {"strategy": "value", "columns": ["amount"], "value": 0}),
    ("filter_rows", {"where": "qty > 1"}),
    ("derive", {"expressions": {"total": "amount * qty"}}),
    ("drop_duplicates", {"subset": ["order_id"]}),
    ("sort_rows", {"by": ["order_date", "order_id"]}),
    ("aggregate", {"group_by": ["city"], "aggs": [{"column": "total", "func": "sum"}, {"func": "size"}],
                   "output": "by_city"}),
]


# ---------------------------------------------------------------------------
# Memory of this process
# ---------------------------------------------------------------------------

def _windows_memory():
    import ctypes
    from ctypes import wintypes

    class Counters(ctypes.Structure):
        _fields_ = [("cb", wintypes.DWORD), ("PageFaultCount", wintypes.DWORD),
                    ("PeakWorkingSetSize", ctypes.c_size_t), ("WorkingSetSize", ctypes.c_size_t),
                    ("QuotaPeakPagedPoolUsage", ctypes.c_size_t), ("QuotaPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t), ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                    ("PagefileUsage", ctypes.c_size_t), ("PeakPagefileUsage", ctypes.c_size_t)]

    counters = Counters()
    counters.cb = ctypes.sizeof(Counters)
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.GetCurrentProcess.restype = wintypes.HANDLE
    read = kernel32.K32GetProcessMemoryInfo  # the psapi function, in kernel32 since Windows 7
    read.argtypes = [wintypes.HANDLE, ctypes.POINTER(Counters), wintypes.DWORD]
    read.restype = wintypes.BOOL
    if not read(kernel32.GetCurrentProcess(), ctypes.byref(counters), counters.cb):
        raise ctypes.WinError(ctypes.get_last_error())
    return counters.WorkingSetSize, counters.PeakWorkingSetSize


def memory_mb():
    """(current, peak) resident memory of this process, in MB."""
    if sys.platform == "win32":
        current, peak = _windows_memory()
        return current / 2**20, peak / 2**20
    import resource
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    peak = peak / 2**20 if sys.platform == "darwin" else peak / 2**10  # bytes on macOS, KB on Linux
    try:
        pages = int(Path("/proc/self/statm").read_text().split()[1])
        current = pages * os.sysconf("SC_PAGE_SIZE") / 2**20
    except (OSError, ValueError, IndexError):
        current = peak
    # Linux updates ru_maxrss lazily: for a moment it can trail the current value, which is part of the peak
    return current, max(peak, current)


def machine() -> Dict[str, Any]:
    from importlib.metadata import version

    import pandas as pd
    import polars as pl
    import pyarrow as pa

    info = {"system": _system(), "machine": platform.machine(), "processor": _processor(), "cpus": os.cpu_count(),
            "python": platform.python_version(), "pandas": pd.__version__, "polars": pl.__version__,
            "pyarrow": pa.__version__, "databroom": version("databroom"),
            "date": dt.datetime.now().strftime("%Y-%m-%d %H:%M")}
    info["ram_gb"] = _ram_gb()
    return info


def _system() -> str:
    if sys.platform == "win32":
        build = int(platform.version().split(".")[-1] or 0)
        return f"Windows {11 if build >= 22000 else platform.release()} (build {build})"  # Windows 11 says release 10
    return f"{platform.system()} {platform.release()}"


def _processor() -> str:
    try:
        if sys.platform == "win32":
            import winreg

            key = winreg.OpenKey(winreg.HKEY_LOCAL_MACHINE, r"HARDWARE\DESCRIPTION\System\CentralProcessor\0")
            return str(winreg.QueryValueEx(key, "ProcessorNameString")[0]).strip()
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return platform.processor() or platform.machine()


def _ram_gb(available: bool = False) -> Optional[float]:
    """Total memory of the machine, or the memory free now, in GB."""
    if sys.platform == "win32":
        import ctypes

        class Status(ctypes.Structure):
            _fields_ = [("dwLength", ctypes.c_ulong), ("dwMemoryLoad", ctypes.c_ulong),
                        ("ullTotalPhys", ctypes.c_ulonglong), ("ullAvailPhys", ctypes.c_ulonglong),
                        ("ullTotalPageFile", ctypes.c_ulonglong), ("ullAvailPageFile", ctypes.c_ulonglong),
                        ("ullTotalVirtual", ctypes.c_ulonglong), ("ullAvailVirtual", ctypes.c_ulonglong),
                        ("sullAvailExtendedVirtual", ctypes.c_ulonglong)]

        status = Status()
        status.dwLength = ctypes.sizeof(Status)
        ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(status))
        return round((status.ullAvailPhys if available else status.ullTotalPhys) / 2**30, 1)
    try:
        if available:
            for line in Path("/proc/meminfo").read_text().splitlines():
                if line.startswith("MemAvailable:"):
                    return round(int(line.split()[1]) / 2**20, 1)
            return None
        return round(os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") / 2**30, 1)
    except (ValueError, OSError, AttributeError):
        return None


# ---------------------------------------------------------------------------
# Data
# ---------------------------------------------------------------------------

def make_data(rows: int, seed: int = 0):
    """Orders made up with a fixed seed: an id, a customer, a city written in several ways, an amount with 5% missing,
    a quantity, a date and a flag. Column names with spaces and capitals, as files often have them."""
    import numpy as np
    import polars as pl

    rng = np.random.default_rng(seed)
    amount = np.round(rng.gamma(2.0, 50.0, rows), 2)
    amount[rng.random(rows) < 0.05] = np.nan
    return pl.DataFrame({
        "Order ID": np.arange(1, rows + 1, dtype=np.int64),
        "Customer": pl.Series(rng.integers(0, 10_000, rows)).cast(pl.String).str.zfill(5),
        "City": pl.Series(CITIES).gather(rng.integers(0, len(CITIES), rows)),
        "Amount": pl.Series(amount).fill_nan(None),
        "Qty": rng.integers(1, 11, rows),
        "Order Date": np.datetime64("2024-01-01") + rng.integers(0, 730, rows).astype("timedelta64[D]"),
        "Paid": rng.random(rows) < 0.8,
    }).with_columns(pl.concat_str([pl.lit("C"), pl.col("Customer")]).alias("Customer"))


def write_excel(df, path: Path) -> None:
    """Excel with openpyxl in write-only mode (no other library needed)."""
    from openpyxl import Workbook

    book = Workbook(write_only=True)
    sheet = book.create_sheet("data")
    sheet.append(df.columns)
    for row in df.iter_rows():
        sheet.append(list(row))
    book.save(path)


def data_files(rows: int, folder: Path, formats: List[str]) -> Dict[str, Path]:
    """The files of ``rows`` rows, written once and kept."""
    folder.mkdir(parents=True, exist_ok=True)
    paths = {fmt: folder / f"orders_{rows}.{EXTENSIONS.get(fmt, fmt)}" for fmt in formats}
    too_many = rows > EXCEL_MAX_ROWS
    missing = [fmt for fmt, path in paths.items() if not path.exists() and not (fmt == "excel" and too_many)]
    if missing:
        df = make_data(rows)
        for fmt in missing:
            print(f"  writing {paths[fmt].name}", flush=True)
            if fmt == "csv":
                df.write_csv(paths[fmt])
            elif fmt == "parquet":
                df.write_parquet(paths[fmt])
            else:
                write_excel(df, paths[fmt])
    return {fmt: path for fmt, path in paths.items() if path.exists()}


# ---------------------------------------------------------------------------
# One measurement (run in a child process)
# ---------------------------------------------------------------------------

def measure(case: str, engine: str, path: str, repeat: int = 1) -> Dict[str, Any]:
    """Time and memory of reading ``path`` (case "read") or of the pipeline on it (case "pipeline")."""
    from databroom import Broom
    from databroom.core import file_io

    seconds: List[float] = []
    start_mb, _ = memory_mb()
    result: Dict[str, Any] = {"start_mb": start_mb}
    if case == "read":
        baseline, _ = memory_mb()
        for _ in range(repeat):
            start = time.perf_counter()
            df, report = file_io.read_file(path, engine=engine)
            seconds.append(time.perf_counter() - start)
            result.update(rows_read=df.shape[0], engine_used=report.engine, fallback=bool(report.fallback_used))
            del df, report
            gc.collect()
    elif case == "pipeline":
        df, report = file_io.read_file(path, engine=engine)
        result.update(engine_used=report.engine)
        gc.collect()
        baseline, _ = memory_mb()
        for _ in range(repeat):
            start = time.perf_counter()
            broom = Broom(df)
            for name, params in PIPELINE:
                broom.apply(name, **params)
            seconds.append(time.perf_counter() - start)
            result.update(rows_left=broom.get_df().shape[0], groups=broom.get_dataset("by_city").shape[0])
            del broom
            gc.collect()
    else:
        raise ValueError(f"unknown case {case!r}")
    _, peak = memory_mb()
    result.update(seconds=min(seconds), median_seconds=statistics.median(seconds), runs=len(seconds),
                  memory_mb=max(peak - baseline, 0.0), peak_mb=peak)
    return result


def _child(args) -> None:
    print(json.dumps(measure(args.case, args.engine, args.path, args.repeat)))


def run_child(case: str, engine: str, path: Path, repeat: int, timeout: int) -> Dict[str, Any]:
    command = [sys.executable, str(Path(__file__).resolve()), "--child", case, engine, str(path),
               "--repeat", str(repeat)]
    try:
        done = subprocess.run(command, capture_output=True, text=True, encoding="utf-8", errors="replace",
                              timeout=timeout, env={**os.environ, "PYTHONWARNINGS": "ignore"})
    except subprocess.TimeoutExpired:
        return {"error": f"more than {timeout} s"}
    if done.returncode != 0:
        return {"error": (done.stderr.strip().splitlines() or ["failed"])[-1]}
    return json.loads(done.stdout.strip().splitlines()[-1])


# ---------------------------------------------------------------------------
# All of them
# ---------------------------------------------------------------------------

def estimate_mb(earlier: List[Dict[str, Any]], case: str, fmt: str, engine: str, rows: int) -> Optional[float]:
    """Peak memory the measurement would need, from the same one on the most rows below ``rows``."""
    done = [m for m in earlier if (m["case"], m["format"], m["engine"]) == (case, fmt, engine) and m["rows"] < rows
            and "peak_mb" in m]
    if not done:
        return None
    last = max(done, key=lambda m: m["rows"])
    start = last.get("start_mb", 0.0)
    return start + (last["peak_mb"] - start) * rows / last["rows"]


def _too_big(earlier, case, fmt, engine, rows, limit_gb: Optional[float]) -> Optional[str]:
    need = estimate_mb(earlier, case, fmt, engine, rows)
    free = _ram_gb(available=True)
    limit = limit_gb if limit_gb is not None else (0.7 * free if free else None)
    if need is None or limit is None or need <= limit * 1024:
        return None
    return f"would need about {need / 1024:.1f} GB; the limit was {limit:.1f} GB ({free} GB free)"


def run_all(sizes: List[int], formats: List[str], engines: List[str], repeat: int, folder: Path,
            timeout: int, earlier: Optional[List[Dict[str, Any]]] = None,
            memory_limit_gb: Optional[float] = None, kinds: Tuple[str, ...] = ("read", "pipeline")) -> Dict[str, Any]:
    from databroom.core import engine as eng

    results: Dict[str, Any] = {"machine": machine(), "repeat": repeat, "threshold_mb": eng.get_threshold_mb(None),
                               "pipeline": [name for name, _ in PIPELINE], "files": [], "measurements": []}
    for rows in sizes:
        print(f"{rows:,} rows", flush=True)
        paths = data_files(rows, folder, sorted(set(formats if "read" in kinds else []) | {"parquet"}))
        for fmt, path in paths.items():
            auto, reason, size = eng.select_engine(str(path), eng.AUTO)
            results["files"].append({"rows": rows, "format": fmt, "size_mb": round(size / 2**20, 3), "auto": auto,
                                     "reason": reason})
        cases = [("read", fmt) for fmt in formats if fmt in paths and "read" in kinds]
        cases += [("pipeline", "parquet")] if "pipeline" in kinds else []
        for case, fmt in cases:
            for engine in engines:
                started = time.perf_counter()
                entry = {"rows": rows, "case": case, "format": fmt, "engine": engine}
                skipped = _too_big((earlier or []) + results["measurements"], case, fmt, engine, rows, memory_limit_gb)
                entry.update({"skipped": skipped} if skipped else run_child(case, engine, paths[fmt], repeat, timeout))
                results["measurements"].append(entry)
                shown = (entry.get("error") or (entry.get("skipped") and f"skipped: {entry['skipped']}")
                         or f"{entry['seconds']:.2f} s, {entry['memory_mb']:.0f} MB")
                print(f"  {case} {fmt} {engine}: {shown} ({time.perf_counter() - started:.0f} s in all)", flush=True)
    return results


def markdown(results: Dict[str, Any]) -> str:
    """The tables of docs/benchmarks.md."""
    info = results["machine"]
    measurements = results["measurements"]
    runs = sorted({m["runs"] for m in measurements if "runs" in m} or {results["repeat"]})
    best = f"{runs[0]}" if len(runs) == 1 else f"{runs[0]} to {runs[-1]}"
    lines = [f"Measured on {info['date']}: {info['system']}, {info['processor']}, {info['cpus']} logical CPUs, "
             f"{info['ram_gb']} GB of RAM; Python {info['python']}, pandas {info['pandas']}, polars {info['polars']}, "
             f"pyarrow {info['pyarrow']}, Databroom {info['databroom']}. Best of {best} runs.", ""]
    for case, fmt, title in [("read", "csv", "Reading a CSV file"), ("read", "parquet", "Reading a Parquet file"),
                             ("read", "excel", "Reading an Excel file"),
                             ("pipeline", "parquet", "The typical pipeline (data read from Parquet)")]:
        rows = sorted({m["rows"] for m in measurements if m["case"] == case and m["format"] == fmt})
        if not rows:
            continue
        lines += [f"**{title}**", "", "| Rows | File | pandas | polars | pandas memory | polars memory |",
                  "|---:|---:|---:|---:|---:|---:|"]
        for count in rows:
            cell = {m["engine"]: m for m in measurements
                    if m["case"] == case and m["format"] == fmt and m["rows"] == count}
            size = next((f["size_mb"] for f in results["files"] if f["rows"] == count and f["format"] == fmt), None)
            lines.append(f"| {count:,} | {_size(size)} | {_time(cell.get('pandas'))} | {_time(cell.get('polars'))} | "
                         f"{_memory(cell.get('pandas'))} | {_memory(cell.get('polars'))} |")
        lines.append("")
    return "\n".join(lines)


def _size(size_mb: Optional[float]) -> str:
    if size_mb is None:
        return "-"
    return f"{size_mb * 1024:.0f} KB" if size_mb < 1 else f"{size_mb:.1f} MB"


def _time(entry) -> str:
    if not entry:
        return "-"
    if entry.get("error"):
        return "failed"
    if entry.get("skipped"):
        return "skipped"
    note = "" if entry.get("engine_used", entry["engine"]) == entry["engine"] else f" ({entry['engine_used']})"
    seconds = entry["seconds"]
    shown = f"{seconds * 1000:.0f} ms" if seconds < 1 else f"{seconds:.2f} s"
    return shown + note


def _memory(entry) -> str:
    if not entry or entry.get("error") or entry.get("skipped"):
        return "-"
    return f"{entry['memory_mb']:,.0f} MB"


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--child", nargs=3, metavar=("CASE", "ENGINE", "PATH"), help=argparse.SUPPRESS)
    parser.add_argument("--rows", type=int, nargs="+", default=SIZES)
    parser.add_argument("--cases", nargs="+", default=["read", "pipeline"], choices=["read", "pipeline"])
    parser.add_argument("--formats", nargs="+", default=FORMATS, choices=FORMATS)
    parser.add_argument("--engines", nargs="+", default=ENGINES, choices=ENGINES)
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--data", type=Path, default=HERE / "data")
    parser.add_argument("--out", type=Path)
    parser.add_argument("--append", action="store_true", help="add to the results already in --out")
    parser.add_argument("--memory-limit-gb", type=float, help="skip what would need more (default: 70%% of free)")
    parser.add_argument("--timeout", type=int, default=1800, help="seconds for one measurement")
    parser.add_argument("--markdown", type=Path, metavar="RESULTS", help="print the tables of a results file")
    args = parser.parse_args(argv)
    if args.child:
        args.case, args.engine, args.path = args.child
        _child(args)
        return 0
    if args.markdown:
        print(markdown(json.loads(args.markdown.read_text(encoding="utf-8"))))
        return 0
    out = args.out or HERE / "results" / f"{platform.system().lower()}-{dt.date.today().isoformat()}.json"
    earlier = json.loads(out.read_text(encoding="utf-8")) if args.append and out.exists() else None
    results = run_all(args.rows, args.formats, args.engines, args.repeat, args.data, args.timeout,
                      earlier["measurements"] if earlier else None, args.memory_limit_gb, tuple(args.cases))
    if earlier:  # a new measurement replaces the earlier one of the same rows, case, format and engine
        for key, fields in (("files", ("rows", "format")), ("measurements", ("rows", "case", "format", "engine"))):
            new = {tuple(entry[f] for f in fields) for entry in results[key]}
            earlier[key] = [e for e in earlier[key] if tuple(e[f] for f in fields) not in new] + results[key]
        results = earlier
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(results, indent=2), encoding="utf-8")
    print(f"\n{out}\n\n{markdown(results)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
