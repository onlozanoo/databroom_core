"""Workflow tests do not depend on how much memory the computer has free."""

import pytest

from databroom.core import memory


@pytest.fixture(autouse=True)
def plenty_of_memory(monkeypatch):
    monkeypatch.setattr(memory, "available_memory", lambda: 64 * 2**30)
