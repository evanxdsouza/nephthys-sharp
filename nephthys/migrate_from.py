# Copy an existing Nephthys database (such as one on Coolify) into this one.
#
# The entrypoint runs this before the migrations when MIGRATE_FROM_DATABASE_URL
# is set. It brings this database to the schema version of the old one, copies
# every row, and records the import so a restart never repeats it. The normal
# migrations then upgrade the copy to the current schema.
import asyncio
import io
import logging
import os
import subprocess
import sys

import asyncpg
from piccolo.apps.migrations.commands.base import BaseMigrationManager

from nephthys.piccolo_app import APP_CONFIG

MARKER_TABLE = "nephthys_imported_from"

logging.basicConfig(
    level=logging.INFO, format="[migrate_from/%(levelname)s] %(message)s"
)


async def public_tables(conn: asyncpg.Connection) -> set[str]:
    rows = await conn.fetch(
        "SELECT tablename FROM pg_tables WHERE schemaname = 'public'"
    )
    return {r["tablename"] for r in rows}


async def ran_migrations(conn: asyncpg.Connection, tables: set[str]) -> set[str]:
    if "migration" not in tables:
        return set()
    rows = await conn.fetch(
        "SELECT name FROM migration WHERE app_name = $1", APP_CONFIG.app_name
    )
    return {r["name"] for r in rows}


def piccolo(*args: str) -> None:
    subprocess.run(["piccolo", "migrations", *args], check=True)


def ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


async def reset(conn: asyncpg.Connection) -> None:
    """Drop the tables, enums, functions and sequences in public, but not
    anything an extension owns."""
    not_extension = """NOT EXISTS (
        SELECT 1 FROM pg_depend d WHERE d.objid = o.oid AND d.deptype = 'e')"""
    tables = await conn.fetch(
        f"""SELECT o.oid::regclass::text AS name, o.relkind::text AS relkind FROM pg_class o
        JOIN pg_namespace n ON n.oid = o.relnamespace
        WHERE n.nspname = 'public' AND o.relkind IN ('r', 'p', 'v', 'm', 'S')
        AND {not_extension}"""
    )
    types = await conn.fetch(
        f"""SELECT o.oid::regtype::text AS name FROM pg_type o
        JOIN pg_namespace n ON n.oid = o.typnamespace
        WHERE n.nspname = 'public' AND o.typtype IN ('e', 'd') AND {not_extension}"""
    )
    functions = await conn.fetch(
        f"""SELECT o.oid::regprocedure::text AS name FROM pg_proc o
        JOIN pg_namespace n ON n.oid = o.pronamespace
        WHERE n.nspname = 'public' AND {not_extension}"""
    )
    relation = {"v": "VIEW", "m": "MATERIALIZED VIEW", "S": "SEQUENCE"}
    drops = [(relation.get(r["relkind"], "TABLE"), r["name"]) for r in tables]
    drops += [("TYPE", r["name"]) for r in types]
    drops += [("FUNCTION", r["name"]) for r in functions]
    async with conn.transaction():
        for kind, name in drops:
            await conn.execute(f"DROP {kind} IF EXISTS {name} CASCADE")


async def copy_order(conn: asyncpg.Connection, tables: list[str]) -> list[str]:
    """Tables ordered so every table comes after the ones it references."""
    rows = await conn.fetch(
        """
        SELECT c.relname AS child, p.relname AS parent
        FROM pg_constraint k
        JOIN pg_class c ON c.oid = k.conrelid
        JOIN pg_class p ON p.oid = k.confrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE k.contype = 'f' AND n.nspname = 'public'
        """
    )
    parents = {t: set() for t in tables}
    for r in rows:
        if (
            r["child"] in parents
            and r["parent"] in parents
            and r["child"] != r["parent"]
        ):
            parents[r["child"]].add(r["parent"])
    ordered: list[str] = []
    while parents:
        ready = sorted(t for t, ps in parents.items() if not ps - set(ordered))
        if not ready:
            raise RuntimeError(f"Circular foreign keys between {sorted(parents)}")
        ordered += ready
        for t in ready:
            del parents[t]
    return ordered


async def columns(conn: asyncpg.Connection, table: str) -> list[str]:
    rows = await conn.fetch(
        """
        SELECT column_name FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = $1
        ORDER BY ordinal_position
        """,
        table,
    )
    return [r["column_name"] for r in rows]


async def run(source_url: str, target_url: str) -> None:
    src = await asyncpg.connect(source_url)
    dst = await asyncpg.connect(target_url)
    try:
        dst_tables = await public_tables(dst)
        if MARKER_TABLE in dst_tables:
            logging.info("This database was already imported, skipping")
            return
        if "Ticket" in dst_tables and await dst.fetchval(
            'SELECT EXISTS (SELECT 1 FROM "Ticket")'
        ):
            raise RuntimeError(
                "This database already has tickets, so it was not replaced. "
                "Import into a new, empty database"
            )

        src_tables = await public_tables(src)
        source_ids = await ran_migrations(src, src_tables)
        manager = BaseMigrationManager()
        known = manager.get_migration_ids(
            manager.get_migration_modules(APP_CONFIG.resolved_migrations_folder_path)
        )
        source_known = [i for i in known if i in source_ids]
        if not source_known:
            raise RuntimeError("The source database has no Nephthys migrations")
        target_id = source_known[-1]
        newer_unknown = sorted(i for i in source_ids - set(known) if i > target_id)
        if newer_unknown:
            raise RuntimeError(
                f"The source database ran migrations this version doesn't have: {newer_unknown}. "
                "Deploy a version of Nephthys Plus that includes them"
            )
        missing = [i for i in known if i <= target_id and i not in source_ids]
        if missing:
            raise RuntimeError(f"The source database skipped migrations: {missing}")

        if dst_tables:
            # The app may have started once on the empty database. Start over
            # from nothing, so it can be migrated to the old database's version
            logging.info("Clearing what this app wrote on its first start")
            await reset(dst)
        logging.info(f"Migrating this database to {target_id}")
        piccolo("forwards", APP_CONFIG.app_name, f"--migration_id={target_id}")

        dst_tables = await public_tables(dst)
        shared = [t for t in src_tables & dst_tables if t != "migration"]
        async with dst.transaction():
            for table in await copy_order(dst, shared):
                cols = [
                    c
                    for c in await columns(src, table)
                    if c in await columns(dst, table)
                ]
                col_list = ", ".join(ident(c) for c in cols)
                buf = io.BytesIO()
                await src.copy_from_query(
                    f"SELECT {col_list} FROM {ident(table)}",
                    output=buf,
                    format="binary",
                )
                buf.seek(0)
                await dst.copy_to_table(
                    table, source=buf, columns=cols, format="binary"
                )
                for col in cols:
                    seq = await dst.fetchval(
                        "SELECT pg_get_serial_sequence($1, $2)", ident(table), col
                    )
                    if seq:
                        await dst.execute(
                            f"SELECT setval($1, COALESCE((SELECT MAX({ident(col)}) FROM {ident(table)}), 0) + 1, false)",
                            seq,
                        )
                count = await dst.fetchval(f"SELECT COUNT(*) FROM {ident(table)}")
                logging.info(f"Copied {count} rows into {table}")
            await dst.execute(
                f"CREATE TABLE {MARKER_TABLE} (imported_at TIMESTAMPTZ NOT NULL DEFAULT now())"
            )
            await dst.execute(f"INSERT INTO {MARKER_TABLE} DEFAULT VALUES")
    finally:
        await src.close()
        await dst.close()

    logging.info("Import done, running the remaining migrations")
    piccolo("forwards", APP_CONFIG.app_name)


def main() -> None:
    source_url = os.environ.get("MIGRATE_FROM_DATABASE_URL", "").strip()
    target_url = os.environ.get("DATABASE_URL", "").strip()
    if not source_url:
        return
    if not target_url:
        sys.exit("DATABASE_URL is not set")
    try:
        asyncio.run(run(source_url, target_url))
    except Exception as e:
        logging.error(f"Could not import the old database: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
