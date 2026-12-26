"""Write tests/fixtures/pipelines/<version>/: pipelines saved by an earlier version of Databroom and the results that
version gave with pandas and with polars. tests/core/test_old_pipelines.py runs them with this version.

Each tag is installed in turn, without dependencies, into a Python environment that already has them, and a small
script runs there with that version: it reads tests/fixtures/pipelines/data/orders.csv, applies the steps of each
pipeline that the version can run, saves the pipeline with ``save_pipeline`` and the result as Parquet.

    python tools/pipeline_fixtures.py --python <throwaway env>/python [--tags v0.5.0 databroom-v0.9.3]

Use a throwaway environment: its ``databroom`` is replaced by each tag. The fixtures are written once per tag; a later
run only adds tags that are missing, unless --force.

The fixtures of a release go in its own tag, so they are written before it exists, from the commit that has the version:

    python tools/pipeline_fixtures.py --python <env>/python --tags databroom-v1.0.2 --rev HEAD
"""

import argparse
import io
import shutil
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
FIXTURES = ROOT / "tests" / "fixtures" / "pipelines"
TAGS = [
    "v0.5.0", "v0.6.0", "databroom-v0.7.0", "databroom-v0.7.1", "databroom-v0.8.0",
    "databroom-v0.9.0", "databroom-v0.9.1", "databroom-v0.9.2", "databroom-v0.9.3", "databroom-v1.0.0",
    "databroom-v1.0.1", "databroom-v1.0.2",
]

# Runs inside the environment with the old version installed. Only uses what every version since 0.5 has
# (Broom.from_file, Broom.apply, add_dataset, save_pipeline, registry.exists), plus apply_function, macros, rows removed
# by hand and comments on steps when the version has them.
WRITER = r'''
import json, os, sys
from importlib.metadata import version

import pandas as pd

out_dir, data_dir = (os.path.abspath(p) for p in sys.argv[1:3])
os.makedirs(os.path.join(out_dir, "expected"), exist_ok=True)
os.chdir(out_dir)

from databroom import Broom
from databroom.core import registry

# relative and with "/", so the saved pipelines work on any system
ORDERS = os.path.relpath(os.path.join(data_dir, "orders.csv")).replace(os.sep, "/")
CLIENTS = os.path.relpath(os.path.join(data_dir, "clients.csv")).replace(os.sep, "/")
OWN = hasattr(Broom, "apply_function")
if OWN:
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import own_function

MACRO = {
    "name": "tidy_city",
    "title": "Tidy the city",
    "steps": [
        {"function": "transform_text", "kwargs": {"columns": ["city"], "steps": ["strip", "upper"]}},
        {"function": "filter_rows", "kwargs": {"where": "amount > 0"}},
    ],
    "fields": [{"name": "column", "targets": [{"step": 0, "param": "columns"}]}],
}

PIPELINES = {
    "cleaning": [("clean_columns", {}), ("clean_rows", {}), ("drop_duplicates", {})],
    "catalog": [
        ("clean_columns", {"remove_empty": False}),
        ("filter_rows", {"where": "amount > 0"}),
        ("handle_missing", {"strategy": "value", "columns": ["qty"], "value": 0}),
        ("derive", {"expressions": {"total": "amount * qty"}}),
        ("cast_types", {"types": {"order_date": "date"}}),
        ("date_transform", {"column": "order_date", "operation": "part", "part": "month", "alias": "month"}),
        ("replace_values", {"columns": ["status"], "mapping": {"paid": "PAID"}}),
        ("case_when", {"alias": "size", "rules": [{"when": "total >= 500", "then": "big"}], "default": "small"}),
        ("bin_values", {"column": "amount", "edges": [0, 100, 1000, 10000], "labels": ["low", "mid", "high"],
                        "alias": "band"}),
        ("transform_text", {"columns": ["city"], "steps": ["strip", "upper"]}),
        ("rename_columns", {"mapping": {"customer_name": "customer"}}),
        ("sort_rows", {"by": ["total"], "descending": True}),
    ],
    "integration": [
        ("clean_columns", {"remove_empty": False}),
        ("handle_missing", {"strategy": "drop_all"}),
        ("cast_types", {"types": {"customer_id": "int"}}),
        ("@dataset", {}),
        ("join", {"other": "clients", "on": ["customer_id"], "how": "left"}),
        ("aggregate", {"group_by": ["segment"], "aggs": [{"column": "amount", "func": "sum"}, {"func": "size"}]}),
        ("sort_rows", {"by": ["segment"]}),
    ],
    "validation": [
        ("clean_columns", {"remove_empty": False}),
        ("validate", {"checks": [{"type": "not_null", "column": "customer_name"},
                                 {"type": "range", "column": "amount", "min": 0, "max": 1000}], "mode": "flag"}),
    ],
}
if OWN:
    PIPELINES["own"] = [
        ("clean_columns", {"remove_empty": False}),
        ("@function", {"column": "amount", "rate": 0.19}),
        ("macro", {"definition": MACRO, "params": {"column": ["city"]}}),
    ]
COMMENTS = {}  # the comment of some steps, by pipeline and position
if registry.exists("remove_rows"):  # 1.0.1, like the comments
    PIPELINES["by_hand"] = [
        ("clean_columns", {"remove_empty": False}),
        ("remove_rows", {"rows": [1, [3, 4]]}),
        ("filter_rows", {"where": "amount > 0"}),
    ]
    COMMENTS["by_hand"] = {1: "Checked with the **shop**:\n\n- the refund\n- the empty row and a repeated one",
                           2: "Only *paid* amounts"}


def run(engine, steps):
    try:
        broom = Broom.from_file(ORDERS, engine=engine)
    except TypeError:
        if engine != "pandas":
            raise
        broom = Broom.from_file(ORDERS)
    for name, kwargs in steps:
        if name == "@dataset":
            broom.add_dataset("clients", CLIENTS)
        elif name == "@function":
            broom.apply_function(own_function.add_tax, **kwargs)
        else:
            broom.apply(name, **kwargs)
    return broom


report = {"databroom": version("databroom"), "python": sys.version.split()[0], "pandas": pd.__version__,
          "pipelines": {}}
try:
    import polars
    report["polars"] = polars.__version__
except ImportError:
    pass
for name, steps in PIPELINES.items():
    entry = report["pipelines"][name] = {"left_out": [], "engines": []}
    kept = []
    for step in steps:  # the steps this version runs with pandas
        if not step[0].startswith("@") and not registry.exists(step[0]):
            entry["left_out"].append(f"{step[0]}: not in this version")
            continue
        try:
            run("pandas", kept + [step])
        except Exception as exc:
            entry["left_out"].append(f"{step[0]}: {type(exc).__name__}: {exc}"[:300])
            continue
        kept.append(step)
    for engine in ("pandas", "polars"):
        try:
            broom = run(engine, kept)
        except Exception as exc:
            entry[f"{engine}_error"] = f"{type(exc).__name__}: {exc}"[:300]
            continue
        df = broom.get_df()
        frame = df if isinstance(df, pd.DataFrame) else df.to_pandas()
        frame.reset_index(drop=True).to_parquet(os.path.join("expected", f"{name}.{engine}.parquet"), index=False)
        if engine == "pandas":
            broom.save_pipeline(f"{name}.json")
            if name in COMMENTS:  # they enter through the pipeline's steps; this version runs and saves them
                with open(f"{name}.json", encoding="utf-8") as f:
                    document = json.load(f)
                for position, text in COMMENTS[name].items():
                    document["steps"][position]["comment"] = text
                with open(f"{name}.json", "w", encoding="utf-8") as f:
                    json.dump(document, f)
                broom = Broom.from_file(ORDERS, engine=engine)
                broom.run_pipeline(path=f"{name}.json")
                broom.save_pipeline(f"{name}.json")
        entry["engines"].append(engine)
import shutil
shutil.rmtree("logs", ignore_errors=True)  # early versions always wrote a debug log
with open("info.json", "w", encoding="utf-8") as f:
    json.dump(report, f, indent=1, ensure_ascii=False)
    f.write("\n")
print(json.dumps(report))
'''

OWN_FUNCTION = '''import pandas as pd
from databroom.custom import Column


def add_tax(df: pd.DataFrame, column: Column, rate: float = 0.19) -> pd.DataFrame:
    """Add a column with the tax included.

    Args:
        column: the amount
        rate: the tax rate
    """
    df[column + "_with_tax"] = df[column] * (1 + rate)
    return df
'''


def version_of(tag: str) -> str:
    return tag.rsplit("-v", 1)[-1].lstrip("v")


def extract(tag: str, folder: Path) -> None:
    archive = subprocess.run(["git", "archive", "--format=tar", tag], cwd=ROOT, check=True, capture_output=True).stdout
    with tarfile.open(fileobj=io.BytesIO(archive)) as tar:
        tar.extractall(folder, filter="data") if sys.version_info >= (3, 12) else tar.extractall(folder)


def write(fixtures: Path, tags: list, scripts: dict, description: str) -> None:
    """Run ``writer.py`` (of ``scripts``: name -> text) with each version, to fill its folder in ``fixtures``."""
    parser = argparse.ArgumentParser(description=description, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--python", required=True, help="python of a throwaway environment with the dependencies")
    parser.add_argument("--tags", nargs="*", default=tags)
    parser.add_argument("--rev", help="with one tag that does not exist yet: the commit to take that version from")
    parser.add_argument("--force", action="store_true", help="write again the tags that already have fixtures")
    args = parser.parse_args()
    if args.rev and len(args.tags) != 1:
        parser.error("--rev is for a single tag")
    with tempfile.TemporaryDirectory(prefix="databroom-fixtures-") as tmp:
        tmp = Path(tmp)
        for name, text in scripts.items():
            (tmp / name).write_text(text, encoding="utf-8")
        for tag in args.tags:
            out = fixtures / version_of(tag)
            if out.exists() and not args.force:
                print(f"{tag}: already written ({out.relative_to(ROOT)})")
                continue
            source = tmp / tag
            extract(args.rev or tag, source)
            subprocess.run([args.python, "-m", "pip", "install", "-q", "--no-deps", "--force-reinstall", str(source)],
                           check=True)
            if out.exists():
                shutil.rmtree(out)
            result = subprocess.run([args.python, "-I", str(tmp / "writer.py"), str(out), str(fixtures / "data")],
                                    cwd=tmp, capture_output=True, text=True, encoding="utf-8")
            if result.returncode != 0:
                sys.exit(f"{tag} failed:\n{result.stderr}")
            print(f"{tag}: {result.stdout.strip().splitlines()[-1][:300]}")


if __name__ == "__main__":
    write(FIXTURES, TAGS, {"writer.py": WRITER, "own_function.py": OWN_FUNCTION}, __doc__)
