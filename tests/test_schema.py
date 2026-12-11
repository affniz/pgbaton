import threading
import uuid

import psycopg
import pytest

import pgrelay
from pgrelay.schema import VERSION

from .conftest import DSN, scalar


def test_install_is_idempotent(schema, autoconn):
    assert pgrelay.install(autoconn, schema) == VERSION
    assert pgrelay.install(autoconn, schema) == VERSION
    assert pgrelay.check(autoconn, schema) == VERSION
    assert scalar(autoconn, f"SELECT count(*) FROM {schema}.schema_version") == 1


def test_check_reports_a_missing_schema(autoconn):
    with pytest.raises(pgrelay.SchemaNotInstalled):
        pgrelay.check(autoconn, "nothing_here")


async def test_async_install_and_check():
    name = f"t_{uuid.uuid4().hex[:12]}"
    async with await psycopg.AsyncConnection.connect(DSN, autocommit=True) as aconn:
        try:
            assert await pgrelay.ainstall(aconn, name) == VERSION
            assert await pgrelay.acheck(aconn, name) == VERSION
        finally:
            await aconn.execute(f"DROP SCHEMA {name} CASCADE")


def test_concurrent_installs_do_not_race():
    name = f"t_{uuid.uuid4().hex[:12]}"
    errors = []

    def install():
        try:
            with psycopg.connect(DSN, autocommit=True) as c:
                pgrelay.install(c, name)
        except Exception as exc:  # pragma: no cover - the failure we're testing for
            errors.append(exc)

    threads = [threading.Thread(target=install) for _ in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    try:
        assert errors == []
    finally:
        with psycopg.connect(DSN, autocommit=True) as c:
            c.execute(f"DROP SCHEMA IF EXISTS {name} CASCADE")


def test_schema_sql_can_be_applied_by_another_tool():
    name = f"t_{uuid.uuid4().hex[:12]}"
    with psycopg.connect(DSN, autocommit=True) as c:
        try:
            c.execute(pgrelay.schema_sql(name))
            assert pgrelay.check(c, name) == VERSION
            # and install() afterwards finds nothing to do
            assert pgrelay.install(c, name) == VERSION
        finally:
            c.execute(f"DROP SCHEMA {name} CASCADE")


@pytest.mark.parametrize("bad", ["Public", "a-b", "x; DROP TABLE y", "", "1abc"])
def test_schema_names_are_validated(bad):
    with pytest.raises(ValueError):
        pgrelay.schema_sql(bad)


def test_cli_prints_sql(capsys):
    from pgrelay.__main__ import main

    assert main(["sql", "--schema", "relay"]) == 0
    assert "CREATE TABLE relay.outbox" in capsys.readouterr().out
