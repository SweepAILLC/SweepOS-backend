import pytest


@pytest.fixture(autouse=True)
def _fresh_meta_rate_guard(monkeypatch):
    """Each test starts with no Meta cool-downs, held in memory (never a shared Redis)."""
    from app.services import meta_rate_guard

    monkeypatch.setattr(meta_rate_guard, "_redis", lambda: None)
    meta_rate_guard._reset_for_tests()
    yield
    meta_rate_guard._reset_for_tests()
