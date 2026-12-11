"""pgbaton install [DSN] | pgbaton sql [--schema NAME] [--from-version N]"""

import argparse
import os
import sys

import psycopg

from .schema import VERSION, install, schema_sql


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="pgbaton", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    p_install = sub.add_parser("install", help="create or upgrade the tables")
    p_install.add_argument(
        "dsn",
        nargs="?",
        default=os.environ.get("DATABASE_URL"),
        help="connection string (default: $DATABASE_URL)",
    )
    p_install.add_argument("--schema", default="pgbaton")
    p_sql = sub.add_parser("sql", help="print the DDL, for your own migration tool")
    p_sql.add_argument("--schema", default="pgbaton")
    p_sql.add_argument("--from-version", type=int, default=0)
    args = parser.parse_args(argv)

    if args.command == "sql":
        print(schema_sql(args.schema, from_version=args.from_version))
        return 0
    if not args.dsn:
        parser.error("give a connection string or set DATABASE_URL")
    with psycopg.connect(args.dsn, autocommit=True) as conn:
        install(conn, args.schema)
    print(f"pgbaton schema {args.schema!r} is at version {VERSION}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
