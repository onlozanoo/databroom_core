"""Print the oldest versions pyproject.toml allows, one ``name==version`` per line (a pip constraints file).

CI's minimum-versions job installs with them: ``pip install -e ".[dev]" -c <(python tools/minimum_versions.py)``.
Runs on Python 3.10, which has no tomllib: the ``dependencies`` list is read as text.
"""

import re
import sys
from pathlib import Path

PYPROJECT = Path(__file__).resolve().parents[1] / "pyproject.toml"


def dependencies(text: str) -> list:
    """The requirements of ``[project] dependencies``."""
    block = re.search(r"^dependencies = \[(.*?)^\]", text, re.M | re.S)
    if block is None:
        raise ValueError("no dependencies list in pyproject.toml")
    return re.findall(r'"([^"]+)"', block.group(1))


def minimum_versions(text: str) -> list:
    """``name==version`` for every requirement with a lower bound (``>=``)."""
    pins = []
    for requirement in dependencies(text):
        match = re.fullmatch(r"([A-Za-z0-9_.\-\[\]]+)\s*>=\s*([0-9][0-9A-Za-z.]*)", requirement.strip())
        if match is None:
            raise ValueError(f"no lower bound to pin in {requirement!r}")
        pins.append(f"{match.group(1)}=={match.group(2)}")
    return pins


def main() -> int:
    print("\n".join(minimum_versions(PYPROJECT.read_text(encoding="utf-8"))))
    return 0


if __name__ == "__main__":
    sys.exit(main())
