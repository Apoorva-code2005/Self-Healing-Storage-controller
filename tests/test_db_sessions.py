"""Requests run in parallel, so each needs its own SQLite connection (sharing one gave random 500s)."""
from __future__ import annotations

import app.main as main


def test_each_request_gets_its_own_connection_and_its_writes_are_kept(tmp_path, monkeypatch):
    monkeypatch.setenv("DATABASE_PATH", str(tmp_path / "m.db"))
    monkeypatch.setattr(main, "_db_connection", None)

    first, second = main.get_db_session(), main.get_db_session()
    a, b = next(first), next(second)
    try:
        assert a is not b
        a.execute("CREATE TABLE note (text TEXT)")
        a.execute("INSERT INTO note VALUES ('kept')")
    finally:
        next(first, None)  # request finished
        next(second, None)

    later = main.get_db_session()
    assert next(later).execute("SELECT text FROM note").fetchone()[0] == "kept"
    next(later, None)
