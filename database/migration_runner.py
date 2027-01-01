import hashlib
import re
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from time import perf_counter_ns

from sqlalchemy import text

from config.database import engine

MIGRATIONS_DIR = Path(__file__).resolve().parent / "sql"

MIGRATION_LOCK_ID = 726451903

LEGACY_TRANSACTION_WRAPPED_MIGRATION_VERSIONS = frozenset({
    5,
    7,
    8,
    9,
    10,
    11,
    12,
    13,
})

MIGRATION_FILENAME_PATTERN = re.compile(
    r"^(?P<version>\d{3,})_(?P<name>[a-z0-9][a-z0-9_]*)\.sql$"
)

# Transaction-control statements are prohibited inside migration files.
TRANSACTION_CONTROL_PATTERN = re.compile(
    r"""
    ^\s*
    (?:
        BEGIN(?:\s+(?:WORK|TRANSACTION))?
        | START\s+TRANSACTION
        | COMMIT(?:\s+(?:WORK|TRANSACTION))?
        | END(?:\s+(?:WORK|TRANSACTION))?
        | ROLLBACK(?:\s+(?:WORK|TRANSACTION))?
        | ABORT(?:\s+(?:WORK|TRANSACTION))?
        | SAVEPOINT\b
        | RELEASE(?:\s+SAVEPOINT)?\b
        | PREPARE\s+TRANSACTION
    )\b
    """,
    re.IGNORECASE | re.VERBOSE,
)

# Remove comments and quoted literals before checking SQL statements.
SQL_IGNORED_CONTENT_PATTERN = re.compile(
    r"""
    --[^\r\n]*
    | /\*.*?\*/
    | '(?:''|[^'])*'
    | "(?:""|[^"])*"
    | \$(?P<tag>[A-Za-z_][A-Za-z_0-9]*|)\$.*?\$(?P=tag)\$
    """,
    re.IGNORECASE | re.DOTALL | re.VERBOSE,
)


@dataclass(frozen=True)
class MigrationFile:
    version: int
    name: str
    path: Path


def discover_migrations(
    migrations_dir: Path | None = None,
) -> list[MigrationFile]:
    """
    Discover and validate SQL migration files.

    Returns migrations sorted by version.
    Does not execute any SQL.
    """

    if migrations_dir is None:
        migrations_dir = MIGRATIONS_DIR

    if not migrations_dir.exists():
        raise FileNotFoundError(
            f"Migration directory not found: {migrations_dir}"
        )

    if not migrations_dir.is_dir():
        raise NotADirectoryError(
            f"Expected a directory: {migrations_dir}"
        )

    migration_files = list(migrations_dir.glob("*.sql"))

    if not migration_files:
        raise ValueError(
            f"No SQL migration files found in: {migrations_dir}"
        )

    migrations = []
    discovered_versions = set()

    for file_path in migration_files:
        match = MIGRATION_FILENAME_PATTERN.fullmatch(file_path.name)

        if match is None:
            raise ValueError(
                f"Invalid migration filename: {file_path.name}"
            )

        version = int(match.group("version"))

        if version in discovered_versions:
            raise ValueError(
                f"Duplicate migration version found: {version}"
            )

        discovered_versions.add(version)

        migrations.append(
            MigrationFile(
                version=version,
                name=file_path.name,
                path=file_path.resolve(),
            )
        )

    migrations.sort(key=lambda migration: migration.version)

    expected_versions = list(range(1, len(migrations) + 1))
    actual_versions = [
        migration.version for migration in migrations
    ]

    if actual_versions != expected_versions:
        raise ValueError(
            "Migration version sequence is invalid. "
            f"Expected: {expected_versions}; "
            f"Found: {actual_versions}"
        )

    return migrations


def calculate_checksum(migration_path: Path) -> str:
    """
    Calculate the SHA-256 checksum of a migration file.
    Reads the file in chunks.
    """

    sha256 = hashlib.sha256()

    with migration_path.open("rb") as migration_file:
        for chunk in iter(
            lambda: migration_file.read(1024 * 1024),
            b"",
        ):
            sha256.update(chunk)

    return sha256.hexdigest()


def get_applied_migrations() -> dict[int, dict]:
    """
    Retrieve registered migration history from PostgreSQL.
    """

    query = text("""
        SELECT
            migration_version,
            migration_name,
            checksum_sha256,
            applied_at
        FROM audit.schema_migrations
        ORDER BY migration_version;
    """)

    with engine.connect() as connection:
        result = connection.execute(query)

        return {
            row._mapping["migration_version"]: {
                "name": row._mapping["migration_name"],
                "checksum": row._mapping["checksum_sha256"],
                "applied_at": row._mapping["applied_at"],
            }
            for row in result
        }


def get_pending_migrations(
    migrations_dir: Path | None = None,
) -> list[MigrationFile]:
    """
    Compare local migration files with registered database history.

    Raises an error if an applied migration was modified
    or if a registered migration file is missing locally.
    """

    local_migrations = discover_migrations(migrations_dir)
    applied_migrations = get_applied_migrations()

    local_versions = {
        migration.version for migration in local_migrations
    }

    missing_versions = (
        set(applied_migrations) - local_versions
    )

    if missing_versions:
        raise RuntimeError(
            "Registered migrations are missing locally: "
            f"{sorted(missing_versions)}"
        )

    pending_migrations = []

    for migration in local_migrations:
        registered = applied_migrations.get(migration.version)

        if registered is None:
            pending_migrations.append(migration)
            continue

        if registered["name"] != migration.name:
            raise RuntimeError(
                f"Migration name mismatch for version "
                f"{migration.version}: "
                f"database={registered['name']}, "
                f"local={migration.name}"
            )

        local_checksum = calculate_checksum(migration.path)

        if local_checksum.lower() != registered["checksum"].lower():
            raise RuntimeError(
                f"Checksum mismatch for migration "
                f"{migration.version}: {migration.name}. "
                "An applied migration must not be modified."
            )

    return pending_migrations



def _mask_ignored_sql_content(sql: str) -> str:
    """
    Mask comments and quoted content while preserving string positions.

    This prevents transaction keywords inside comments or literals
    from being interpreted as SQL transaction-control statements.
    """

    def mask(match: re.Match) -> str:
        return "".join(
            "\n" if char == "\n"
            else "\r" if char == "\r"
            else " "
            for char in match.group()
        )

    return SQL_IGNORED_CONTENT_PATTERN.sub(mask, sql)


def _get_sql_statement_spans(
    cleaned_sql: str,
) -> list[tuple[int, int, str]]:
    """
    Return SQL statement positions and cleaned statement content.

    Semicolons inside comments and quoted content have already
    been masked before this function is called.
    """

    statements = []
    statement_start = 0

    for match in re.finditer(";", cleaned_sql):
        statement_end = match.end()
        statement_content = cleaned_sql[
            statement_start:match.start()
        ].strip()

        if statement_content:
            statements.append(
                (
                    statement_start,
                    statement_end,
                    statement_content,
                )
            )

        statement_start = statement_end

    trailing_statement = cleaned_sql[statement_start:].strip()

    if trailing_statement:
        statements.append(
            (
                statement_start,
                len(cleaned_sql),
                trailing_statement,
            )
        )

    return statements


def validate_migration_sql(
    migration_sql: str,
    migration_name: str,
    *,
    allow_outer_transaction_wrapper: bool = False,
) -> str:
    """
    Validate migration SQL and return executable SQL.

    The runner owns transaction boundaries.

    A strictly matched outer BEGIN/COMMIT pair is supported
    only for explicitly authorized legacy migrations.
    All other transaction-control statements are rejected.
    """

    cleaned_sql = _mask_ignored_sql_content(migration_sql)
    statements = _get_sql_statement_spans(cleaned_sql)

    if not statements:
        raise ValueError(
            f"Migration contains no executable SQL: {migration_name}"
        )

    execution_sql = migration_sql

    if allow_outer_transaction_wrapper:
        first_statement = statements[0][2]
        last_statement = statements[-1][2]

        has_outer_begin = bool(
            re.fullmatch(
                r"BEGIN(?:\s+(?:WORK|TRANSACTION))?",
                first_statement,
                re.IGNORECASE,
            )
        )

        has_outer_commit = bool(
            re.fullmatch(
                r"COMMIT(?:\s+(?:WORK|TRANSACTION))?",
                last_statement,
                re.IGNORECASE,
            )
        )

        if (
            len(statements) < 2
            or not has_outer_begin
            or not has_outer_commit
        ):
            raise ValueError(
                f"Legacy migration {migration_name} must have "
                "one outer BEGIN/COMMIT transaction wrapper."
            )

        # Remove only the verified outer wrapper statements.
        # Preserve line breaks and the original file separately
        # for checksum calculation.
        execution_chars = list(migration_sql)

        wrapper_spans = (
            statements[0][:2],
            statements[-1][:2],
        )

        for start, end in wrapper_spans:
            for index in range(start, end):
                if execution_chars[index] not in "\r\n":
                    execution_chars[index] = " "

        execution_sql = "".join(execution_chars)

    # Validate the SQL that will actually be executed.
    cleaned_execution_sql = _mask_ignored_sql_content(
        execution_sql
    )

    execution_statements = _get_sql_statement_spans(
        cleaned_execution_sql
    )

    for _, _, statement in execution_statements:
        if TRANSACTION_CONTROL_PATTERN.match(statement):
            raise ValueError(
                f"Transaction-control statements are not allowed "
                f"in migration {migration_name}. "
                "The migration runner manages transactions."
            )

    return execution_sql



def execute_migration(connection, migration: MigrationFile) -> int:
    """
    Execute one migration and register its history.

    The caller must provide an active database transaction.

    Returns execution duration in milliseconds.
    """

    if not connection.in_transaction():
        raise RuntimeError(
            "Migration execution requires an active transaction."
        )

    # Read once so the executed SQL and registered checksum
    # always refer to exactly the same file contents.
    migration_bytes = migration.path.read_bytes()

    if not migration_bytes.strip():
        raise ValueError(
            f"Migration file is empty: {migration.name}"
        )

    checksum = hashlib.sha256(migration_bytes).hexdigest()
    migration_sql = migration_bytes.decode("utf-8")

    migration_sql = validate_migration_sql(
        migration_sql,
        migration.name,
        allow_outer_transaction_wrapper=(
            migration.version
            in LEGACY_TRANSACTION_WRAPPED_MIGRATION_VERSIONS
        ),
    )

    started_at = perf_counter_ns()

    connection.exec_driver_sql(migration_sql)

    execution_duration_ms = (
        perf_counter_ns() - started_at
    ) // 1_000_000

    # Register history in the same transaction as the migration.
    connection.execute(
        text("""
            INSERT INTO audit.schema_migrations (
                migration_version,
                migration_name,
                checksum_sha256,
                applied_at,
                execution_duration_ms
            )
            VALUES (
                :version,
                :name,
                :checksum,
                clock_timestamp(),
                :duration
            );
        """),
        {
            "version": migration.version,
            "name": migration.name,
            "checksum": checksum,
            "duration": execution_duration_ms,
        },
    )

    return execution_duration_ms


def acquire_migration_lock(connection) -> None:
    """
    Acquire a PostgreSQL session-level advisory lock.

    The lock remains active across transaction commits.
    """

    if connection.in_transaction():
        raise RuntimeError(
            "Acquire the migration lock outside an active transaction."
        )

    try:
        connection.execute(
            text("SELECT pg_advisory_lock(:lock_id);"),
            {"lock_id": MIGRATION_LOCK_ID},
        )

        connection.commit()

    except Exception:
        # Prevent a potentially locked connection from returning
        # to the SQLAlchemy connection pool.
        connection.invalidate()
        raise


def release_migration_lock(connection) -> None:
    """
    Release the PostgreSQL session-level advisory lock.
    """

    if connection.in_transaction():
        raise RuntimeError(
            "Release the migration lock outside an active transaction."
        )

    result = connection.execute(
        text("SELECT pg_advisory_unlock(:lock_id);"),
        {"lock_id": MIGRATION_LOCK_ID},
    )

    unlocked = result.scalar_one()
    connection.commit()

    if not unlocked:
        raise RuntimeError(
            "Migration advisory lock was not held by this connection."
        )


@contextmanager
def migration_lock(connection):
    """
    Manage advisory-lock acquisition and safe cleanup.

    Invalidates the connection if cleanup fails.
    """

    acquire_migration_lock(connection)

    try:
        yield

    finally:
        try:
            # Clear any unfinished transaction before unlocking.
            if connection.in_transaction():
                connection.rollback()

            release_migration_lock(connection)

        except Exception:
            connection.invalidate()
            raise



def bootstrap_migration_history() -> None:
    """
    Initialize migration history only for a fresh database.

    Migration 013 creates audit.schema_migrations.
    Existing application objects without migration history
    indicate an inconsistent database and must not be repaired
    automatically.
    """

    table_exists_query = text("""
        SELECT to_regclass('audit.schema_migrations') IS NOT NULL;
    """)

    with engine.connect() as connection:
        table_exists = connection.execute(
            table_exists_query
        ).scalar_one()

    if not table_exists:
        # Do not initialize migration history over an existing
        # application database.
        existing_objects_query = text("""
            SELECT EXISTS (
                SELECT 1
                FROM pg_class AS c
                JOIN pg_namespace AS n
                    ON n.oid = c.relnamespace
                WHERE n.nspname IN (
                    'raw',
                    'staging',
                    'marts',
                    'audit',
                    'bronze',
                    'quality',
                    'silver',
                    'gold'
                )
                AND c.relkind IN (
                    'r', 'p', 'v', 'm', 'f', 'S'
                )
            );
        """)

        with engine.connect() as connection:
            has_existing_objects = connection.execute(
                existing_objects_query
            ).scalar_one()

        if has_existing_objects:
            raise RuntimeError(
                "Cannot initialize migration history: "
                "application objects already exist, but "
                "audit.schema_migrations is missing. "
                "Verify the database history manually."
            )

        migrations = discover_migrations()

        bootstrap_migration = next(
            (
                migration
                for migration in migrations
                if migration.version == 13
            ),
            None,
        )

        if bootstrap_migration is None:
            raise RuntimeError(
                "Cannot initialize migration history: "
                "migration 013 was not found locally."
            )

        print(
            "Migration history table not found. "
            "Initializing using migration 013."
        )

        with engine.begin() as connection:
            connection.execute(
                text("CREATE SCHEMA IF NOT EXISTS audit;")
            )

        with engine.begin() as connection:
            execute_migration(
                connection,
                bootstrap_migration,
            )

        print("Migration history initialized successfully.")
        return

    applied_migrations = get_applied_migrations()

    if 13 not in applied_migrations:
        raise RuntimeError(
            "Migration history table exists, but migration 013 "
            "is not registered. Automatic history repair is "
            "not supported. Verify the existing database history."
        )



def run_migrations() -> list[str]:
    """
    Apply all pending migrations in version order.

    Uses:
    - A session-level advisory lock.
    - An independent transaction for each migration.
    - Atomic SQL execution and history registration.

    Returns the names of successfully applied migrations.
    """

    applied_migrations = []

    with (
        engine.connect() as lock_connection,
        migration_lock(lock_connection),
    ):
        bootstrap_migration_history()

        pending_migrations = get_pending_migrations()

        if not pending_migrations:
            print("Database is already up to date.")
            return applied_migrations

        for migration in pending_migrations:
            print(
                f"Applying migration "
                f"{migration.version:03d}: {migration.name}"
            )

            with engine.begin() as connection:
                duration = execute_migration(
                    connection,
                    migration,
                )

            applied_migrations.append(migration.name)

            print(
                f"Successfully applied {migration.name} "
                f"({duration} ms)"
            )

        print(
            f"\nSuccessfully applied "
            f"{len(applied_migrations)} migration(s)."
        )

    return applied_migrations
