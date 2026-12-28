"""Exact MySQL identity equality and explicitly invoked collation migration."""

import re
from typing import Any, Dict, Sequence, Tuple

from strider.core.exceptions import MigrationError

MYSQL_IDENTITY_COLLATION = "utf8mb4_0900_bin"
_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,63}$")


def require_innodb(cursor, *tables):
    # 先持有元数据锁，避免检查与实际 DML 之间换表。
    for table in tables:
        if not _IDENTIFIER.fullmatch(table):
            raise ValueError("无效的 MySQL 表名")
        cursor.execute(f"SELECT 1 FROM `{table}` LIMIT 0")
        cursor.fetchall()
    params = ",".join(["%s"] * len(tables))
    cursor.execute(
        "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() "
        f"AND TABLE_NAME IN ({params}) AND ENGINE='InnoDB'", tables,
    )
    if {name for name, in cursor.fetchall()} != set(tables):
        raise MigrationError("业务和证据必须位于当前数据库的 InnoDB 表")


def _identity_columns(db: Any, table: str, columns: Sequence[str]) -> Dict[str, Tuple[Any, ...]]:
    for name in (table, *columns):
        if not _IDENTIFIER.fullmatch(name):
            raise ValueError(f"Invalid MySQL identity identifier: {name!r}")
    conn, cursor = db.get_connection()
    try:
        cursor.execute(
            "SELECT COLUMN_NAME,DATA_TYPE,CHARACTER_MAXIMUM_LENGTH,IS_NULLABLE,"
            "COLUMN_DEFAULT,EXTRA,COLUMN_COMMENT,COLLATION_NAME "
            "FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s",
            (table,),
        )
        return {str(row[0]): tuple(row) for row in cursor.fetchall() if row[0] in columns}
    finally:
        db.close_connection(conn, cursor)


def validate_mysql_identity_columns(db: Any, table: str, columns: Sequence[str]) -> None:
    """Reject ambiguous equality; never change an existing schema as a side effect."""
    actual = _identity_columns(db, table, columns)
    mismatched = [name for name in columns if name not in actual or actual[name][7] != MYSQL_IDENTITY_COLLATION]
    if mismatched:
        raise MigrationError(
            f"MySQL identity columns {table}.{','.join(mismatched)} require "
            f"{MYSQL_IDENTITY_COLLATION}; stop writers, back up, and explicitly call "
            "migrate_mysql_identity_columns(db, table, columns) before continuing"
        )


def migrate_mysql_identity_columns(db: Any, table: str, columns: Sequence[str]) -> bool:
    """Explicit, restartable DDL for existing VARCHAR IDs, preserving their values.

    Stop all writers and back up before calling. MySQL commits each ALTER
    independently; rerunning after partial completion only alters remaining
    columns. Missing tables are left for the owner's normal schema initializer.
    """
    actual = _identity_columns(db, table, columns)
    clauses = []
    params = []
    for name in columns:
        if name not in actual:
            continue
        _, kind, width, nullable, default, extra, comment, collation = actual[name]
        if collation == MYSQL_IDENTITY_COLLATION:
            continue
        if kind != "varchar" or extra:
            raise MigrationError(f"Migrate {table}.{name} explicitly: only ordinary VARCHAR identity columns are supported")
        clause = (
            f"MODIFY COLUMN `{name}` VARCHAR({int(width)}) CHARACTER SET utf8mb4 "
            f"COLLATE {MYSQL_IDENTITY_COLLATION} "
            + ("NULL" if nullable == "YES" else "NOT NULL")
        )
        if default is not None:
            clause += " DEFAULT %s"
            params.append(default)
        elif nullable == "YES":
            clause += " DEFAULT NULL"
        if comment:
            clause += " COMMENT %s"
            params.append(comment)
        clauses.append(clause)
    if not clauses:
        return False
    conn, cursor = db.get_connection()
    try:
        cursor.execute(f"ALTER TABLE `{table}` " + ", ".join(clauses), tuple(params))
        conn.commit()
    finally:
        db.close_connection(conn, cursor)
    return True
