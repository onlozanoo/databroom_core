"""The generated documentation covers every registered operation."""

from pathlib import Path

from databroom.core import registry

DOCS = Path(__file__).resolve().parent.parent / "docs"


def test_operations_reference_lists_every_operation():
    text = (DOCS / "operations.md").read_text(encoding="utf-8")
    missing = [name for name in registry.names() if f"### {name}\n" not in text]
    assert not missing, f"Regenerate docs with 'python tools/gen_docs.py': {missing}"


def test_coverage_has_final_matrix():
    text = (DOCS / "coverage.md").read_text(encoding="utf-8")
    assert "<!-- matrix:start -->" in text and text.count("\n| ") >= 44 + 44


def test_public_api_reference_is_current():
    import importlib.util

    spec = importlib.util.spec_from_file_location("gen_docs", DOCS.parent / "tools" / "gen_docs.py")
    gen_docs = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(gen_docs)
    text = (DOCS / "public-api.md").read_text(encoding="utf-8")
    assert gen_docs.public_api_md() in text, "Regenerate docs with 'python tools/gen_docs.py'"
