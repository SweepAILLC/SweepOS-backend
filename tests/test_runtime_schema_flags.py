"""Schema-guard flags are set only when the guard succeeded, so a lock_timeout miss retries."""
import pytest

from app.services import call_library_service as cls
from app.services import fathom_ingest as fi


@pytest.fixture(autouse=True)
def _reset(monkeypatch):
    monkeypatch.setattr(cls, "_call_title_override_column_ensured", False)
    monkeypatch.setattr(fi, "_fathom_media_columns_ensured", False)
    monkeypatch.setattr(cls, "_runtime_ensure_disabled", lambda: False)


def test_call_library_flag_stays_unset_on_failure(monkeypatch):
    calls = []
    monkeypatch.setattr(cls, "ensure_columns", lambda *a, **k: calls.append(1) or False)
    cls._ensure_call_title_override_column(object())
    cls._ensure_call_title_override_column(object())
    assert len(calls) == 2 and cls._call_title_override_column_ensured is False
    monkeypatch.setattr(cls, "ensure_columns", lambda *a, **k: True)
    cls._ensure_call_title_override_column(object())
    assert cls._call_title_override_column_ensured is True


def test_fathom_flag_stays_unset_on_failure(monkeypatch):
    monkeypatch.setattr(fi, "ensure_columns", lambda *a, **k: False)
    fi._ensure_fathom_media_columns(object())
    assert fi._fathom_media_columns_ensured is False
