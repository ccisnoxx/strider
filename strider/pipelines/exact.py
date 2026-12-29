"""F11 专用只读事务。所有目标、提交和收据共享同一 InnoDB 快照。"""

from contextlib import contextmanager

from pymysql import MySQLError

from strider.core.schema_limits import MAX_PIPELINE_ID_LENGTH, validate_bounded_identifier
from strider.db.identity import require_innodb
from strider.db.mysqldb import MysqlDB
from strider.diagnostics import InventoryUnavailable
from strider.pipelines.commit_evidence import CommitEvidenceError, decode_commit
from strider.pipelines.receipt import MysqlReceiptStore


class _EvidenceRange:
    """首查记录精确范围。不能把随机 commit_id 的最大值当作提交水位。"""

    def __init__(self, cursor, run, sink, table, kind):
        self.cursor, self.run, self.sink, self.kind = cursor, run, sink, kind
        self.commit = kind == "commit"
        target = "sink_id" if self.commit else "pipeline_name"
        self.key = "commit_id" if self.commit else "id"
        self.after = "" if self.commit else 0
        # 表名已经过 require_innodb 的标识符检查。收据按主键向前，避免每页重新排序整组。
        index = "by_sink" if self.commit else "PRIMARY"
        self.query = (f"FROM `{table}` FORCE INDEX (`{index}`) WHERE run_id=%s AND {target}=%s "
                      f"AND BINARY run_id=%s AND BINARY {target}=%s")
        self.params = (run, sink, run, sink)
        cursor.execute(f"SELECT COUNT(*) {self.query}", self.params)
        (self.total,), = cursor.fetchall()
        self.query += f" AND {self.key}>%s ORDER BY {self.key} LIMIT %s"

    def fetch(self, offset, limit, expired):
        params = (*self.params, self.after, limit)
        # 先限定大 JSON 的累计长度，再读取同一快照中的实际列，避免驱动一次缓冲整个大批。
        if self.commit:
            self.cursor.execute(
                "SELECT commit_id,OCTET_LENGTH(CAST(result AS CHAR CHARACTER SET utf8mb4)) " + self.query, params,
            )
            sizes = self.cursor.fetchall()
            if len(sizes) != limit:
                raise CommitEvidenceError("提交索引缺页")
            size, keys = 0, []
            for cid, length in sizes:
                size += length
                if size > 4 * 1024 * 1024:
                    break
                keys.append(cid)
            if not keys:
                raise CommitEvidenceError("单条提交超出读取上限")
            if expired():
                return None
            limit = len(keys)
            columns = "commit_id,request_id,target_table,fencing_token,write_policy,result"
        else:
            columns = "id,request_id,fencing_token,item_key"
        self.cursor.execute(f"SELECT {columns} {self.query}", (*self.params, self.after, limit))
        rows = self.cursor.fetchall()
        if len(rows) != limit:
            raise CommitEvidenceError("证据行数不符")
        if expired():
            return None
        result = []
        for index, row in enumerate(rows):
            if row[0] <= self.after:
                raise CommitEvidenceError("证据主键未严格推进")
            self.after = row[0]
            if self.commit:
                if self.after != keys[index]:
                    raise CommitEvidenceError("提交索引与明细不符")
                data = decode_commit(self.run, self.sink, row)
                data["kind"] = self.kind
            else:
                rid, req, token, item = row
                if not req or not item or type(token) is not int or token < 0:
                    raise CommitEvidenceError("收据身份不完整")
                data = dict(kind=self.kind, run_id=self.run, sink_id=self.sink, receipt_id=rid,
                            request_id=req, fencing_token=token, item_key=item)
            result.append(data)
        return result


@contextmanager
def mysql_snapshot(store, run, sinks, *, for_send=False):
    if (not isinstance(store, MysqlReceiptStore) or not isinstance(store._db, MysqlDB)
            or not store._db._receipt_endpoint or not sinks or len(sinks) != len(set(sinks))):
        raise ValueError("专项读取要求独占 MySQL 连接和唯一的目标清单")
    for sink in sinks:
        validate_bounded_identifier(sink, "sink_id", MAX_PIPELINE_ID_LENGTH)
    db = store._db
    conn, cursor = db.get_connection()
    try:
        mode = "READ WRITE" if for_send else "READ ONLY"
        cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, " + mode)
        # 与写端相同，显式 begin 使 DBUtils 不会在事务内部重连并重放某次查询。
        conn.begin()
        require_innodb(cursor, store._receipt_table, store.commit_table)
        if for_send:
            # 先锁本运行的两个索引范围，再建立一致性读。缺行也必须保护间隙。
            # 读非索引列以锁住聚簇记录，COUNT(*) 只锁二级索引，不能阻止按主键改业务字段。
            # NOWAIT 避免与仍在写的事务互等。普通 F11 不增加锁或更改事务属性。
            for table, index in ((store._receipt_table, "uniq_sink_receipt"), (store.commit_table, "by_sink")):
                cursor.execute(
                    f"SELECT MAX(fencing_token) FROM `{table}` FORCE INDEX (`{index}`) WHERE run_id=%s FOR SHARE NOWAIT",
                    (run,),
                )
                cursor.fetchall()
        identity = "SELECT DATABASE(),@@server_uuid,CONNECTION_ID()"
        cursor.execute(identity)
        (database, server, thread), = cursor.fetchall()
        if not server or database != db._db:
            raise CommitEvidenceError("证据库身份不符")
        ranges = []
        for sink in sinks:
            for kind, table in (("commit", store.commit_table), ("receipt", store._receipt_table)):
                part = _EvidenceRange(cursor, run, sink, table, kind)
                ranges.append(((kind, sink), part.total, part.fetch))

        def verify(expired):
            cursor.execute(identity)
            (current,) = cursor.fetchall()
            if for_send and not cursor.connection.server_status & 1:  # SERVER_STATUS_IN_TRANS
                raise InventoryUnavailable("commit", "lost_read_transaction")
            if tuple(current) != (database, server, thread):
                raise CommitEvidenceError("只读事务连接变化")

        yield (server, database, store.receipt_scope, store.commit_table), ranges, verify
    finally:
        try:
            conn.rollback()
        except (MySQLError, OSError) as exc:
            raise InventoryUnavailable("commit", "lost_read_transaction") from exc
        finally:
            db.close_connection(conn, cursor)
