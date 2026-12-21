"""The declared dependencies agree with each other, and CI can pin their lower bounds (docs/compatibility.md)."""

import importlib.util
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("minimum_versions", ROOT / "tools" / "minimum_versions.py")
minimum_versions = importlib.util.module_from_spec(spec)
spec.loader.exec_module(minimum_versions)
TEXT = (ROOT / "pyproject.toml").read_text(encoding="utf-8")


def test_every_dependency_has_a_lower_bound_ci_can_pin():
    pins = minimum_versions.minimum_versions(TEXT)
    assert len(pins) == len(minimum_versions.dependencies(TEXT))
    assert "pandas==2.1.0" in pins and "polars==1.37.0" in pins and "pyarrow==16.0.0" in pins


def test_requirements_txt_and_the_cli_extra_are_the_dependencies():
    declared = sorted(minimum_versions.dependencies(TEXT))
    requirements = [line.strip() for line in (ROOT / "requirements.txt").read_text(encoding="utf-8").splitlines()
                    if line.strip() and not line.startswith("#")]
    assert sorted(requirements) == declared
    cli = TEXT.split("\ncli = [", 1)[1].split("]", 1)[0]
    assert sorted(item.strip().strip(",").strip('"') for item in cli.split("\n") if item.strip()) == declared


def test_a_requirement_without_lower_bound_is_reported():
    try:
        minimum_versions.minimum_versions('dependencies = [\n    "pandas"\n]\n')
    except ValueError as error:
        assert "pandas" in str(error)
    else:
        raise AssertionError("a requirement without >= must stop CI")
