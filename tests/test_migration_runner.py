
from contextlib import nullcontext
from unittest.mock import Mock
import hashlib

import pytest

from database import migration_runner
from database.migration_runner import (
    MigrationFile,
    calculate_checksum,
    discover_migrations,
    execute_migration,
    get_pending_migrations,
)


# ---------------------------------------------------------
# Migration discovery tests
# ---------------------------------------------------------


def test_discover_migrations_returns_sorted_versions(tmp_path):
    (tmp_path / "002_add_customers.sql").write_text("")
    (tmp_path / "001_create_schema.sql").write_text("")

    migrations = discover_migrations(tmp_path)

    assert [migration.version for migration in migrations] == [1, 2]


def test_discover_migrations_rejects_invalid_filename(tmp_path):
    (tmp_path / "invalid_migration.sql").write_text("")

    with pytest.raises(ValueError, match="Invalid migration filename"):
        discover_migrations(tmp_path)


def test_discover_migrations_rejects_duplicate_versions(tmp_path):
    (tmp_path / "001_create_schema.sql").write_text("")
    (tmp_path / "001_add_schema.sql").write_text("")

    with pytest.raises(ValueError, match="Duplicate migration version"):
        discover_migrations(tmp_path)


def test_discover_migrations_rejects_missing_versions(tmp_path):
    (tmp_path / "001_create_schema.sql").write_text("")
    (tmp_path / "003_add_customers.sql").write_text("")

    with pytest.raises(ValueError, match="version sequence is invalid"):
        discover_migrations(tmp_path)


# ---------------------------------------------------------
# Checksum tests
# ---------------------------------------------------------


def test_calculate_checksum_returns_sha256(tmp_path):
    migration_file = tmp_path / "001_test.sql"
    content = b"test migration"

    migration_file.write_bytes(content)

    checksum = calculate_checksum(migration_file)

    assert checksum == hashlib.sha256(content).hexdigest()
    assert len(checksum) == 64


# ---------------------------------------------------------
# Pending migration tests
# ---------------------------------------------------------


def test_get_pending_migrations_returns_empty_when_all_applied(
    tmp_path,
    monkeypatch,
):
    migration_file = tmp_path / "001_create_schema.sql"
    migration_file.write_text("CREATE SCHEMA test;")

    migration = MigrationFile(
        version=1,
        name=migration_file.name,
        path=migration_file,
    )

    checksum = calculate_checksum(migration_file)

    monkeypatch.setattr(
        migration_runner,
        "discover_migrations",
        lambda migrations_dir=None: [migration],
    )

    monkeypatch.setattr(
        migration_runner,
        "get_applied_migrations",
        lambda: {
            1: {
                "name": migration.name,
                "checksum": checksum,
                "applied_at": None,
            }
        },
    )

    assert get_pending_migrations() == []


def test_get_pending_migrations_identifies_new_migration(
    tmp_path,
    monkeypatch,
):
    migration_file = tmp_path / "001_create_schema.sql"
    migration_file.write_text("CREATE SCHEMA test;")

    migration = MigrationFile(
        version=1,
        name=migration_file.name,
        path=migration_file,
    )

    monkeypatch.setattr(
        migration_runner,
        "discover_migrations",
        lambda migrations_dir=None: [migration],
    )

    monkeypatch.setattr(
        migration_runner,
        "get_applied_migrations",
        lambda: {},
    )

    pending = get_pending_migrations()

    assert len(pending) == 1
    assert pending[0].version == 1


def test_get_pending_migrations_rejects_modified_migration(
    tmp_path,
    monkeypatch,
):
    migration_file = tmp_path / "001_create_schema.sql"
    migration_file.write_text("CREATE SCHEMA modified;")

    migration = MigrationFile(
        version=1,
        name=migration_file.name,
        path=migration_file,
    )

    monkeypatch.setattr(
        migration_runner,
        "discover_migrations",
        lambda migrations_dir=None: [migration],
    )

    monkeypatch.setattr(
        migration_runner,
        "get_applied_migrations",
        lambda: {
            1: {
                "name": migration.name,
                "checksum": "0" * 64,
                "applied_at": None,
            }
        },
    )

    with pytest.raises(RuntimeError, match="Checksum mismatch"):
        get_pending_migrations()


def test_get_pending_migrations_rejects_missing_local_file(
    monkeypatch,
):
    monkeypatch.setattr(
        migration_runner,
        "discover_migrations",
        lambda migrations_dir=None: [],
    )

    monkeypatch.setattr(
        migration_runner,
        "get_applied_migrations",
        lambda: {
            1: {
                "name": "001_create_schema.sql",
                "checksum": "a" * 64,
                "applied_at": None,
            }
        },
    )

    with pytest.raises(RuntimeError, match="missing locally"):
        get_pending_migrations()


def test_get_pending_migrations_accepts_custom_directory(
    tmp_path,
    monkeypatch,
):
    migration_file = tmp_path / "001_create_schema.sql"

    migration_file.write_text(
        "CREATE SCHEMA test_schema;",
        encoding="utf-8",
    )

    monkeypatch.setattr(
        migration_runner,
        "get_applied_migrations",
        lambda: {},
    )

    pending = get_pending_migrations(tmp_path)

    assert len(pending) == 1
    assert pending[0].path == migration_file.resolve()


# ---------------------------------------------------------
# Migration SQL validation tests
# ---------------------------------------------------------


@pytest.mark.parametrize(
    "sql",
    [
        "BEGIN;",
        "BEGIN WORK;",
        "START TRANSACTION;",
        "COMMIT;",
        "END;",
        "ROLLBACK;",
        "ABORT;",
        "SAVEPOINT migration_point;",
        "RELEASE SAVEPOINT migration_point;",
        "PREPARE TRANSACTION 'migration_tx';",
    ],
)
def test_validate_migration_sql_rejects_transaction_control(sql):
    with pytest.raises(
        ValueError,
        match="Transaction-control statements",
    ):
        migration_runner.validate_migration_sql(
            sql,
            "014_test.sql",
        )


def test_validate_migration_sql_ignores_comments_and_quoted_content():
    sql = """
        -- BEGIN;
        SELECT 'COMMIT;';
        /* ROLLBACK; */
        SELECT $$ SAVEPOINT ignored_point; $$;
    """

    migration_runner.validate_migration_sql(
        sql,
        "014_test.sql",
    )



# ---------------------------------------------------------
# Legacy transaction wrapper compatibility tests
# ---------------------------------------------------------


def test_validate_migration_sql_accepts_legacy_outer_wrapper():
    sql = """
        BEGIN;

        CREATE TABLE test_table (
            id INTEGER PRIMARY KEY
        );

        COMMIT;
    """

    execution_sql = migration_runner.validate_migration_sql(
        sql,
        "005_test.sql",
        allow_outer_transaction_wrapper=True,
    )

    assert "BEGIN;" not in execution_sql
    assert "COMMIT;" not in execution_sql
    assert "CREATE TABLE test_table" in execution_sql


@pytest.mark.parametrize(
    "sql",
    [
        "CREATE TABLE test_table (id INTEGER); COMMIT;",
        "BEGIN; CREATE TABLE test_table (id INTEGER);",
    ],
)
def test_validate_migration_sql_rejects_incomplete_legacy_wrapper(sql):
    with pytest.raises(
        ValueError,
        match="outer BEGIN/COMMIT transaction wrapper",
    ):
        migration_runner.validate_migration_sql(
            sql,
            "005_test.sql",
            allow_outer_transaction_wrapper=True,
        )


def test_validate_migration_sql_rejects_nested_transaction_control():
    sql = """
        BEGIN;

        CREATE TABLE test_table (id INTEGER);

        COMMIT;

        CREATE TABLE another_table (id INTEGER);

        COMMIT;
    """

    with pytest.raises(
        ValueError,
        match="Transaction-control statements",
    ):
        migration_runner.validate_migration_sql(
            sql,
            "005_test.sql",
            allow_outer_transaction_wrapper=True,
        )


def test_execute_migration_rejects_wrapper_in_new_migration(tmp_path):
    migration_file = tmp_path / "014_invalid_transaction.sql"

    migration_file.write_text(
        "BEGIN; SELECT 1; COMMIT;",
        encoding="utf-8",
    )

    migration = MigrationFile(
        version=14,
        name=migration_file.name,
        path=migration_file,
    )

    connection = Mock()
    connection.in_transaction.return_value = True

    with pytest.raises(
        ValueError,
        match="Transaction-control statements",
    ):
        execute_migration(connection, migration)

    connection.exec_driver_sql.assert_not_called()
    connection.execute.assert_not_called()


def test_execute_legacy_migration_preserves_original_checksum(
    tmp_path,
):
    migration_file = tmp_path / "005_test_migration.sql"

    original_sql = """
        BEGIN;

        CREATE TABLE test_table (
            id INTEGER PRIMARY KEY
        );

        COMMIT;
    """

    migration_file.write_text(
        original_sql,
        encoding="utf-8",
    )

    migration = MigrationFile(
        version=5,
        name=migration_file.name,
        path=migration_file,
    )

    connection = Mock()
    connection.in_transaction.return_value = True

    execute_migration(connection, migration)

    executed_sql = (
        connection.exec_driver_sql.call_args.args[0]
    )

    assert "BEGIN;" not in executed_sql
    assert "COMMIT;" not in executed_sql
    assert "CREATE TABLE test_table" in executed_sql

    history_parameters = connection.execute.call_args.args[1]

    expected_checksum = calculate_checksum(migration_file)

    assert history_parameters["checksum"] == expected_checksum


# ---------------------------------------------------------
# Migration execution tests
# ---------------------------------------------------------


def test_execute_migration_executes_sql_and_registers_history(
    tmp_path,
):
    migration_file = tmp_path / "001_create_schema.sql"

    migration_file.write_text(
        "CREATE SCHEMA test_schema;",
        encoding="utf-8",
    )

    migration = MigrationFile(
        version=1,
        name=migration_file.name,
        path=migration_file,
    )

    connection = Mock()
    connection.in_transaction.return_value = True

    duration = execute_migration(connection, migration)

    connection.exec_driver_sql.assert_called_once_with(
        "CREATE SCHEMA test_schema;"
    )

    connection.execute.assert_called_once()

    history_call = connection.execute.call_args
    parameters = history_call.args[1]

    assert parameters["version"] == 1
    assert parameters["name"] == migration_file.name
    assert parameters["checksum"] == calculate_checksum(migration_file)
    assert parameters["duration"] >= 0

    assert isinstance(duration, int)
    assert duration >= 0


def test_execute_migration_requires_active_transaction(tmp_path):
    migration_file = tmp_path / "001_create_schema.sql"

    migration_file.write_text(
        "CREATE SCHEMA test_schema;"
    )

    migration = MigrationFile(
        version=1,
        name=migration_file.name,
        path=migration_file,
    )

    connection = Mock()
    connection.in_transaction.return_value = False

    with pytest.raises(
        RuntimeError,
        match="active transaction",
    ):
        execute_migration(connection, migration)

    connection.exec_driver_sql.assert_not_called()
    connection.execute.assert_not_called()


def test_execute_migration_rejects_empty_sql_file(tmp_path):
    migration_file = tmp_path / "001_empty_migration.sql"

    migration_file.write_text("   \n")

    migration = MigrationFile(
        version=1,
        name=migration_file.name,
        path=migration_file,
    )

    connection = Mock()
    connection.in_transaction.return_value = True

    with pytest.raises(ValueError, match="file is empty"):
        execute_migration(connection, migration)

    connection.exec_driver_sql.assert_not_called()
    connection.execute.assert_not_called()


def test_execute_migration_does_not_register_history_when_sql_fails(
    tmp_path,
):
    migration_file = tmp_path / "001_invalid_migration.sql"

    migration_file.write_text(
        "INVALID SQL STATEMENT;",
        encoding="utf-8",
    )

    migration = MigrationFile(
        version=1,
        name=migration_file.name,
        path=migration_file,
    )

    connection = Mock()
    connection.in_transaction.return_value = True

    connection.exec_driver_sql.side_effect = Exception(
        "SQL execution failed"
    )

    with pytest.raises(Exception, match="SQL execution failed"):
        execute_migration(connection, migration)

    connection.exec_driver_sql.assert_called_once()
    connection.execute.assert_not_called()


def test_execute_migration_rejects_transaction_control_before_execution(
    tmp_path,
):
    migration_file = tmp_path / "014_invalid_transaction.sql"

    migration_file.write_text(
        "BEGIN; SELECT 1;",
        encoding="utf-8",
    )

    migration = MigrationFile(
        version=14,
        name=migration_file.name,
        path=migration_file,
    )

    connection = Mock()
    connection.in_transaction.return_value = True

    with pytest.raises(
        ValueError,
        match="Transaction-control statements",
    ):
        execute_migration(connection, migration)

    connection.exec_driver_sql.assert_not_called()
    connection.execute.assert_not_called()


# ---------------------------------------------------------
# Advisory lock tests
# ---------------------------------------------------------


def test_acquire_migration_lock_uses_session_level_lock():
    connection = Mock()
    connection.in_transaction.return_value = False

    migration_runner.acquire_migration_lock(connection)

    connection.execute.assert_called_once()

    query = str(connection.execute.call_args.args[0])
    parameters = connection.execute.call_args.args[1]

    assert "pg_advisory_lock" in query
    assert parameters["lock_id"] == migration_runner.MIGRATION_LOCK_ID

    connection.commit.assert_called_once()


def test_acquire_migration_lock_rejects_active_transaction():
    connection = Mock()
    connection.in_transaction.return_value = True

    with pytest.raises(
        RuntimeError,
        match="outside an active transaction",
    ):
        migration_runner.acquire_migration_lock(connection)

    connection.execute.assert_not_called()


def test_acquire_migration_lock_invalidates_connection_on_failure():
    connection = Mock()
    connection.in_transaction.return_value = False

    connection.execute.side_effect = RuntimeError(
        "Database connection failed"
    )

    with pytest.raises(
        RuntimeError,
        match="Database connection failed",
    ):
        migration_runner.acquire_migration_lock(connection)

    connection.invalidate.assert_called_once()


def test_release_migration_lock_releases_session_lock():
    connection = Mock()
    connection.in_transaction.return_value = False

    result = Mock()
    result.scalar_one.return_value = True

    connection.execute.return_value = result

    migration_runner.release_migration_lock(connection)

    connection.execute.assert_called_once()

    query = str(connection.execute.call_args.args[0])
    parameters = connection.execute.call_args.args[1]

    assert "pg_advisory_unlock" in query
    assert parameters["lock_id"] == migration_runner.MIGRATION_LOCK_ID

    connection.commit.assert_called_once()


def test_release_migration_lock_detects_unheld_lock():
    connection = Mock()
    connection.in_transaction.return_value = False

    result = Mock()
    result.scalar_one.return_value = False

    connection.execute.return_value = result

    with pytest.raises(
        RuntimeError,
        match="was not held",
    ):
        migration_runner.release_migration_lock(connection)

    connection.commit.assert_called_once()


def test_migration_lock_releases_lock_when_body_fails(monkeypatch):
    connection = Mock()
    connection.in_transaction.return_value = False

    acquire_lock = Mock()
    release_lock = Mock()

    monkeypatch.setattr(
        migration_runner,
        "acquire_migration_lock",
        acquire_lock,
    )

    monkeypatch.setattr(
        migration_runner,
        "release_migration_lock",
        release_lock,
    )

    with pytest.raises(RuntimeError, match="test failure"):
        with migration_runner.migration_lock(connection):
            raise RuntimeError("test failure")

    acquire_lock.assert_called_once_with(connection)
    release_lock.assert_called_once_with(connection)


def test_migration_lock_invalidates_connection_when_release_fails(
    monkeypatch,
):
    connection = Mock()
    connection.in_transaction.return_value = False

    monkeypatch.setattr(
        migration_runner,
        "acquire_migration_lock",
        Mock(),
    )

    monkeypatch.setattr(
        migration_runner,
        "release_migration_lock",
        Mock(side_effect=RuntimeError("unlock failed")),
    )

    with pytest.raises(RuntimeError, match="unlock failed"):
        with migration_runner.migration_lock(connection):
            pass

    connection.invalidate.assert_called_once()


def test_migration_lock_rolls_back_before_releasing(monkeypatch):
    connection = Mock()
    connection.in_transaction.return_value = True

    release_lock = Mock()

    monkeypatch.setattr(
        migration_runner,
        "acquire_migration_lock",
        Mock(),
    )

    monkeypatch.setattr(
        migration_runner,
        "release_migration_lock",
        release_lock,
    )

    with migration_runner.migration_lock(connection):
        pass

    connection.rollback.assert_called_once()
    release_lock.assert_called_once_with(connection)


# ---------------------------------------------------------
# Migration runner orchestration tests
# ---------------------------------------------------------


def test_run_migrations_applies_each_migration_independently(
    tmp_path,
    monkeypatch,
):
    class FakeEngine:
        def __init__(self):
            self.lock_connection = Mock()
            self.lock_connection.in_transaction.return_value = False

            self.migration_connections = [
                Mock(),
                Mock(),
            ]

            self.begin_calls = 0

        def connect(self):
            return nullcontext(self.lock_connection)

        def begin(self):
            connection = self.migration_connections[
                self.begin_calls
            ]

            self.begin_calls += 1

            return nullcontext(connection)

    fake_engine = FakeEngine()

    migrations = []

    for version in (14, 15):
        path = tmp_path / f"{version:03d}_test.sql"

        path.write_text("SELECT 1;")

        migrations.append(
            MigrationFile(
                version=version,
                name=path.name,
                path=path,
            )
        )

    acquire_lock = Mock()
    release_lock = Mock()
    execute = Mock(side_effect=[10, 20])

    monkeypatch.setattr(
        migration_runner,
        "engine",
        fake_engine,
    )

    monkeypatch.setattr(
        migration_runner,
        "bootstrap_migration_history",
        Mock(),
    )

    monkeypatch.setattr(
        migration_runner,
        "acquire_migration_lock",
        acquire_lock,
    )

    monkeypatch.setattr(
        migration_runner,
        "release_migration_lock",
        release_lock,
    )

    monkeypatch.setattr(
        migration_runner,
        "get_pending_migrations",
        lambda migrations_dir=None: migrations,
    )

    monkeypatch.setattr(
        migration_runner,
        "execute_migration",
        execute,
    )


    applied = migration_runner.run_migrations()

    assert applied == [
        "014_test.sql",
        "015_test.sql",
    ]

    assert fake_engine.begin_calls == 2
    assert execute.call_count == 2

    acquire_lock.assert_called_once_with(
        fake_engine.lock_connection
    )

    release_lock.assert_called_once_with(
        fake_engine.lock_connection
    )


def test_run_migrations_does_nothing_when_no_migrations_are_pending(
    monkeypatch,
):
    class FakeEngine:
        def __init__(self):
            self.lock_connection = Mock()
            self.lock_connection.in_transaction.return_value = False
            self.begin_calls = 0

        def connect(self):
            return nullcontext(self.lock_connection)

        def begin(self):
            self.begin_calls += 1

            raise AssertionError(
                "No migration transaction should be opened."
            )

    fake_engine = FakeEngine()

    monkeypatch.setattr(
        migration_runner,
        "engine",
        fake_engine,
    )

    monkeypatch.setattr(
        migration_runner,
        "bootstrap_migration_history",
        Mock(),
    )

    monkeypatch.setattr(
        migration_runner,
        "acquire_migration_lock",
        Mock(),
    )

    monkeypatch.setattr(
        migration_runner,
        "release_migration_lock",
        Mock(),
    )

    monkeypatch.setattr(
        migration_runner,
        "get_pending_migrations",
        lambda migrations_dir=None: [],
    )

    applied = migration_runner.run_migrations()

    assert applied == []
    assert fake_engine.begin_calls == 0


def test_run_migrations_releases_lock_when_migration_fails(
    tmp_path,
    monkeypatch,
):
    class FakeEngine:
        def __init__(self):
            self.lock_connection = Mock()
            self.lock_connection.in_transaction.return_value = False

            self.migration_connection = Mock()
            self.begin_calls = 0

        def connect(self):
            return nullcontext(self.lock_connection)

        def begin(self):
            self.begin_calls += 1

            return nullcontext(self.migration_connection)

    fake_engine = FakeEngine()

    migration_file = tmp_path / "014_test.sql"
    migration_file.write_text("INVALID SQL;")

    migration = MigrationFile(
        version=14,
        name=migration_file.name,
        path=migration_file,
    )

    acquire_lock = Mock()
    release_lock = Mock()

    execute = Mock(
        side_effect=RuntimeError("Migration execution failed")
    )

    monkeypatch.setattr(
        migration_runner,
        "engine",
        fake_engine,
    )

    monkeypatch.setattr(
        migration_runner,
        "bootstrap_migration_history",
        Mock(),
    )

    monkeypatch.setattr(
        migration_runner,
        "acquire_migration_lock",
        acquire_lock,
    )

    monkeypatch.setattr(
        migration_runner,
        "release_migration_lock",
        release_lock,
    )

    monkeypatch.setattr(
        migration_runner,
        "get_pending_migrations",
        lambda migrations_dir=None: [migration],
    )

    monkeypatch.setattr(
        migration_runner,
        "execute_migration",
        execute,
    )

    with pytest.raises(
        RuntimeError,
        match="Migration execution failed",
    ):
        migration_runner.run_migrations()

    assert fake_engine.begin_calls == 1

    execute.assert_called_once()

    release_lock.assert_called_once_with(
        fake_engine.lock_connection
    )



def test_bootstrap_initializes_fresh_database(tmp_path, monkeypatch):
    connection = Mock()
    connection.execute.side_effect = [
        Mock(scalar_one=Mock(return_value=False)),
        Mock(scalar_one=Mock(return_value=False)),
        Mock(),
    ]

    fake_engine = Mock()
    fake_engine.connect.return_value = nullcontext(connection)
    fake_engine.begin.return_value = nullcontext(connection)

    migration_file = tmp_path / "013_create_schema_migrations.sql"
    migration_file.write_text("CREATE TABLE audit.schema_migrations (...);")

    migration = MigrationFile(
        version=13,
        name=migration_file.name,
        path=migration_file,
    )

    execute = Mock()

    monkeypatch.setattr(migration_runner, "engine", fake_engine)
    monkeypatch.setattr(
        migration_runner,
        "discover_migrations",
        lambda: [migration],
    )
    monkeypatch.setattr(
        migration_runner,
        "execute_migration",
        execute,
    )

    migration_runner.bootstrap_migration_history()

    assert fake_engine.begin.call_count == 2
    execute.assert_called_once_with(connection, migration)


def test_bootstrap_refuses_existing_objects_without_history(monkeypatch):
    connection = Mock()
    connection.execute.side_effect = [
        Mock(scalar_one=Mock(return_value=False)),
        Mock(scalar_one=Mock(return_value=True)),
    ]

    fake_engine = Mock()
    fake_engine.connect.return_value = nullcontext(connection)

    execute = Mock()

    monkeypatch.setattr(migration_runner, "engine", fake_engine)
    monkeypatch.setattr(
        migration_runner,
        "execute_migration",
        execute,
    )

    with pytest.raises(RuntimeError, match="application objects already exist"):
        migration_runner.bootstrap_migration_history()

    fake_engine.begin.assert_not_called()
    execute.assert_not_called()


def test_bootstrap_accepts_valid_existing_history(monkeypatch):
    connection = Mock()
    connection.execute.return_value = Mock(
        scalar_one=Mock(return_value=True)
    )

    fake_engine = Mock()
    fake_engine.connect.return_value = nullcontext(connection)

    get_applied = Mock(return_value=[13])

    monkeypatch.setattr(migration_runner, "engine", fake_engine)
    monkeypatch.setattr(
        migration_runner,
        "get_applied_migrations",
        get_applied,
    )

    migration_runner.bootstrap_migration_history()

    get_applied.assert_called_once()


def test_bootstrap_rejects_history_without_migration_013(monkeypatch):
    connection = Mock()
    connection.execute.return_value = Mock(
        scalar_one=Mock(return_value=True)
    )

    fake_engine = Mock()
    fake_engine.connect.return_value = nullcontext(connection)

    monkeypatch.setattr(migration_runner, "engine", fake_engine)
    monkeypatch.setattr(
        migration_runner,
        "get_applied_migrations",
        Mock(return_value=[1, 2, 3]),
    )

    with pytest.raises(RuntimeError, match="migration 013"):
        migration_runner.bootstrap_migration_history()