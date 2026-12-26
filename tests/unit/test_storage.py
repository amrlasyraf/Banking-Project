"""Connection helpers that can be checked without running services."""
import pytest

from bank_pipeline import storage


class FakeConnection:
    """Records what happened to it, like a psycopg2 connection used with `with`."""

    def __init__(self):
        self.committed = False
        self.rolled_back = False
        self.closed = False

    def __enter__(self):
        return self

    def __exit__(self, error_type, error, traceback):
        if error_type is None:
            self.committed = True
        else:
            self.rolled_back = True
        return False

    def close(self):
        self.closed = True


def test_postgres_connection_commits_and_closes(monkeypatch):
    fake = FakeConnection()
    monkeypatch.setattr(storage.psycopg2, "connect", lambda dsn: fake)
    with storage.postgres_connection("postgresql://example") as conn:
        assert conn is fake
    assert fake.committed and fake.closed


def test_postgres_connection_rolls_back_and_closes_on_error(monkeypatch):
    fake = FakeConnection()
    monkeypatch.setattr(storage.psycopg2, "connect", lambda dsn: fake)
    with pytest.raises(RuntimeError), storage.postgres_connection("postgresql://example"):
        raise RuntimeError("query failed")
    assert fake.rolled_back and not fake.committed and fake.closed
