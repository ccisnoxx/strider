"""任务、派发和封批的只读投影。借用连接时不改变事务生命周期。"""
from __future__ import annotations

from dataclasses import dataclass
import re

from pymysql import MySQLError

from strider.core.schema_limits import MAX_RUN_ID_LENGTH, validate_bounded_identifier
from strider.core.task_batches import MysqlBatchCoordinator
from strider.core.task_dispatch import MysqlTaskDispatchStore
from strider.core.task_source_mysql import MysqlTaskSource, _validate_sql_ident
from strider.db.mysqldb import MysqlConnectionError


@dataclass(frozen=True)
class TaskInventory:
    counts: dict[str, int] | None = None
    missing: str | None = None


def _read(db, query, params, decode):
    try:
        conn, cursor = db.get_connection()
        try:
            cursor.execute(query, params)
            return decode(cursor, cursor.fetchall())
        finally:
            db.close_connection(conn, cursor)
    except (MySQLError, MysqlConnectionError, OSError) as exc:
        schema = exc.args and exc.args[0] in (1054, 1146)
        return TaskInventory(missing="missing_schema" if schema else "unavailable")


def _standard(source):
    return (isinstance(source, MysqlTaskSource) and source.task_state == "state"
            and not source._task_condition and not source._legacy_unleased_mode)


def task_inventory(source: MysqlTaskSource) -> TaskInventory:
    if not _standard(source):
        return TaskInventory(missing="unsupported_source")

    def stock(cursor, rows):
        for state, n, held in rows:
            if type(state) is not int or state not in (0, 2, 1, -1) or (state == 2 and held != n):
                return TaskInventory(missing="invalid_state")
        return TaskInventory(source._counts_from_rows([(state, n) for state, n, _ in rows]))

    return _read(
        source.db, "SELECT state,COUNT(*),COUNT(IF(id IS NOT NULL AND claim_owner<>'' "
        "AND claim_token<>'' AND claim_attempt>0 AND claimed_at IS NOT NULL "
        "AND claim_expires_at IS NOT NULL,1,NULL)) "
        "FROM (SELECT id,state,claim_owner,claim_token,claim_attempt,claimed_at,claim_expires_at,last_error "
        f"FROM `{source.task_table}`) AS t GROUP BY state", (), stock,
    )


def run_settlement(source: MysqlTaskSource, runtime_run_id: str) -> TaskInventory:
    if not _standard(source):
        return TaskInventory(missing="unsupported_source")
    validate_bounded_identifier(runtime_run_id, "runtime_run_id", MAX_RUN_ID_LENGTH)
    owner = runtime_run_id + ":runner"

    def settlement(cursor, rows):
        (done, succeeded, failed, sealed, ok, bad, held), = rows
        if not sealed and not done and not held:
            return TaskInventory(missing="no_run_receipts")
        if sealed != 1 or ok is None or bad is None:
            return TaskInventory(missing="unsettled_run")
        if held or done != succeeded + failed or (ok, bad) != (succeeded, failed):
            return TaskInventory(missing="invalid_run_receipts")
        return TaskInventory(dict(done=done, succeeded=succeeded, failed=failed))

    identity = (source.task_table, owner)
    return _read(
        source.db,
        "SELECT r.*,s.*,EXISTS(SELECT 1 FROM "
        f"`{source.task_table}` t WHERE BINARY t.claim_owner=%s AND (state=2 OR "
        "(state IN (1,-1) AND NOT EXISTS (SELECT 1 FROM strider_task_run_results led "
        "WHERE led.source_table=%s AND led.claim_owner=%s AND led.task_id=CAST(t.id AS CHAR) "
        "AND led.outcome=t.state)))) "
        "FROM (SELECT COUNT(*),COUNT(IF(outcome=1,1,NULL)) AS ok,COUNT(IF(outcome=-1,1,NULL)) AS bad "
        "FROM strider_task_run_results WHERE source_table=%s AND claim_owner=%s) r CROSS JOIN "
        "(SELECT COUNT(*),MAX(succeeded),MAX(failed) FROM strider_task_run_settlements "
        "WHERE source_table=%s AND claim_owner=%s) s", (owner, *identity, *identity, *identity), settlement,
    )


def dispatch_inventory(store: MysqlTaskDispatchStore, runtime_run_id: str) -> TaskInventory:
    if not isinstance(store, MysqlTaskDispatchStore) or store._task_state != "state":
        return TaskInventory(missing="unsupported_dispatch")
    validate_bounded_identifier(runtime_run_id, "runtime_run_id", MAX_RUN_ID_LENGTH)
    dispatch, tree = store._dispatch_table, store._tree_table

    def inventory(cursor, rows):
        (active, unsettled, sources, table, batches, bid, epoch, invalid, pending, orphan), = rows
        if (invalid or orphan or sources > 1 or batches > 1
                or (sources and store._task_table and store._task_table != table)):
            return TaskInventory(missing="dispatch_identity_mismatch")
        if sources:
            try:
                _validate_sql_ident(table, "task_table")
            except ValueError:
                return TaskInventory(missing="invalid_source")
            owner = runtime_run_id + ":runner"
            if bid:
                cursor.execute(
                    "SELECT source_table,batch_id,batch_epoch,origin FROM strider_batch_runs "
                    "WHERE BINARY runtime_run_id=%s LIMIT 2", (runtime_run_id,),
                )
                decisions = cursor.fetchall()
                if (len(decisions) != 1 or decisions[0][0] != table or str(decisions[0][1]) != bid
                        or decisions[0][2] != epoch or decisions[0][3] not in ("new", "takeover")):
                    return TaskInventory(missing="dispatch_batch_mismatch")
            else:
                cursor.execute(
                    "SELECT 1 FROM strider_task_run_settlements WHERE source_table=%s AND claim_owner=%s",
                    (table, owner),
                )
                if len(cursor.fetchall()) != 1:
                    return TaskInventory(missing="dispatch_source_missing")
            if active:
                # 仅活动派发应继续持有源租约。终态行在合法接管后可以保留旧令牌。
                cursor.execute(
                    f"SELECT 1 FROM `{dispatch}` d LEFT JOIN `{table}` t "
                    "ON BINARY CAST(t.id AS CHAR)=d.task_id AND t.state=2 AND BINARY t.claim_owner=%s "
                    "AND BINARY t.claim_token=d.claim_token "
                    + ("AND t.batch_epoch=d.batch_epoch " if bid else "")
                    + "WHERE BINARY d.run_id=%s AND BINARY d.status IN ('STAGED','PUBLISHING','PUBLISHED') "
                    "AND t.id IS NULL LIMIT 1", (owner, runtime_run_id),
                )
                if cursor.fetchall():
                    return TaskInventory(missing="dispatch_lease_mismatch")
        return TaskInventory(dict(active=active, unsettled=unsettled, pending_nodes=pending))

    # 从树侧 LEFT JOIN，派发被移除、令牌错代时不能把未决节点吞成零。
    return _read(
        store._db,
        "SELECT a.*,b.* FROM (SELECT "
        "COUNT(IF(BINARY status IN ('STAGED','PUBLISHING','PUBLISHED'),1,NULL)) AS active, "
        "COUNT(IF(BINARY status IN ('COMPLETED','FAILED') AND source_settled=0,1,NULL)) AS unsettled, "
        "COUNT(DISTINCT BINARY task_table),MIN(task_table),COUNT(DISTINCT BINARY batch_id,IFNULL(batch_epoch,0)), "
        "MIN(batch_id),MIN(batch_epoch),COUNT(IF(task_table='' OR claim_token='' OR dispatch_id='' OR task_id='' OR source_settled NOT IN (0,1) "
        "OR (batch_id='' AND batch_epoch IS NOT NULL) OR (batch_id<>'' AND IFNULL(batch_epoch,0)<1) "
        "OR BINARY status NOT IN ('STAGED','PUBLISHING','PUBLISHED','COMPLETED','FAILED','ABORTED'),1,NULL)) "
        f"AS invalid FROM `{dispatch}` WHERE BINARY run_id=%s) a CROSS JOIN (SELECT "
        "COUNT(IF(BINARY n.status='PENDING',1,NULL)) AS pending, "
        "COUNT(IF(d.dispatch_id IS NULL OR BINARY n.status NOT IN ('PENDING','SUCCEEDED','DEAD','ABORTED'),"
        f"1,NULL)) AS orphan FROM `{tree}` n LEFT JOIN `{dispatch}` d "
        "ON d.dispatch_id=n.dispatch_id AND BINARY d.dispatch_id=n.dispatch_id AND BINARY d.run_id=n.run_id "
        "AND BINARY d.claim_token=n.claim_token AND BINARY d.task_id=n.task_id WHERE BINARY n.run_id=%s) b",
        (runtime_run_id, runtime_run_id), inventory,
    )


def batch_settlement(coordinator: MysqlBatchCoordinator, *, batch_id: str, batch_epoch: int) -> TaskInventory:
    if (not isinstance(coordinator, MysqlBatchCoordinator) or coordinator._legacy_unscoped_batch_table
            or not isinstance(batch_id, str) or not re.fullmatch("[1-9][0-9]{0,9}", batch_id)
            or type(batch_epoch) is not int or not 0 < batch_epoch < 2**64):
        return TaskInventory(missing="invalid_batch_identity")

    def settlement(cursor, rows):
        if len(rows) != 1:
            return TaskInventory(missing="missing_batch")
        stage, closed, total, done, failed = rows[0]
        if stage != "ready" or closed != 1:
            return TaskInventory(missing="batch_not_closed")
        if (any(type(v) is not int for v in (total, done, failed))
                or total != done or not 0 <= failed <= done):
            return TaskInventory(missing="invalid_batch_counts")
        cursor.execute(
            "SELECT COUNT(*),COUNT(DISTINCT BINARY source_table),COUNT(IF(origin='new',1,NULL)),"
            "COUNT(IF(closed_by='local',1,NULL)),COUNT(IF(closed_by IN ('local','peer') "
            "AND origin IN ('new','takeover'),1,NULL)) "
            f"FROM `{coordinator.batch_runs_table}` WHERE BINARY coordinator=%s AND BINARY batch_name=%s "
            "AND batch_id=%s AND batch_epoch=%s",
            (coordinator._table, coordinator.batch_name, int(batch_id), batch_epoch),
        )
        (n, sources, opened, local, valid), = cursor.fetchall()
        if not n:
            return TaskInventory(missing="no_opening")
        if sources != 1 or opened != 1 or local != 1 or valid != n:
            return TaskInventory(missing="invalid_opening")
        return TaskInventory(dict(total=total, done=done, succeeded=done - failed, failed=failed))

    return _read(
        coordinator._db, f"SELECT opening_stage,is_done,total_count,done_count,fail_count FROM `{coordinator._table}` "
        "WHERE id=%s AND BINARY batch_name=%s AND batch_epoch=%s LIMIT 2",
        (int(batch_id), coordinator.batch_name, batch_epoch), settlement,
    )
