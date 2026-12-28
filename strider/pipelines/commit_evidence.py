"""MySQL 业务 DML 的逐语句事实与同事务证据，独立于高层重试计数。"""

from collections import Counter
from dataclasses import asdict
import json
import re
from uuid import uuid4

from pymysql.constants import CLIENT
from pymysql.cursors import Cursor

from strider.pipelines import InsertPolicy


class CommitEvidenceError(ValueError):
    """证据不完整或与实际收据不一致。"""


class CommitBatch:
    """显式标记原生事务回调，自定义业务回调继续使用原收据协议。"""

    def __init__(self, target, callback):
        self.target = target
        self.callback = callback

    def __call__(self, conn, cursor, reserved_indices):
        return self.callback(conn, cursor, reserved_indices)


class DmlCursor(Cursor):
    """executemany 可能按字节拆成多条语句，逐条读取 OK 包，避免只看到最后一条。"""

    def __init__(self, connection, policy):
        super().__init__(connection)
        self.policy = policy
        self.statement_sizes = []
        self.records = self.affected = self.warnings = 0
        self.inserted = self.updated = 0

    def execute(self, query, args=None):
        affected = super().execute(query, args)
        message = self._result.message
        info = re.search(rb"Records:\s*(\d+)\s+Duplicates:\s*(\d+)\s+Warnings:\s*(\d+)", message)
        if info:
            count, duplicates, warnings = map(int, info.groups())
        elif not message:
            count, duplicates, warnings = 1, int(affected == 2), self.warning_count
        else:
            raise CommitEvidenceError("无法确认 MySQL 语句执行明细")
        if self.policy == InsertPolicy.UPSERT:
            if self.connection.client_flag & CLIENT.FOUND_ROWS:
                raise CommitEvidenceError("FOUND_ROWS 无法可靠区分未变化的单行更新")
            # 默认连接的 Duplicates 只计实际改变的行，未改变的行贡献 0。
            updated = duplicates
            inserted = affected - 2 * updated
        else:
            updated, inserted = 0, affected
        if not (0 <= inserted <= inserted + updated <= count):
            raise CommitEvidenceError("MySQL DML 结果与实际处理量不一致")
        self.records += count
        self.affected += affected
        self.warnings += warnings
        self.inserted += inserted
        self.updated += updated
        self.statement_sizes.append(count)
        return affected

    def outcome(self, reserved, duplicates):
        from strider.pipelines.receipt import CommitResult

        if self.records != reserved:
            raise CommitEvidenceError("DML 行数与预留收据不一致")
        committed = self.inserted + self.updated
        return CommitResult(
            ok=True, committed_count=committed, duplicate_count=duplicates,
            status=_status(committed, reserved), receipt_reserved_count=reserved,
            inserted_count=self.inserted, updated_count=self.updated,
            ignored_count=reserved - committed, warning_count=self.warnings,
            affected_rows=self.affected,
        )


def _status(committed, reserved):
    if not committed:
        return "ignored"
    return "committed" if committed == reserved else "partial_ignored"


def record_commit(cursor, store, context, sink, target, policy, result, sizes, first_key):
    # 同一请求的原生批写由 fence 串行化。首个新收据自增 ID 可核对合法拆批顺序。
    cursor.execute(
        f"SELECT id FROM `{store._receipt_table}` WHERE run_id=%s AND request_id=%s "
        "AND item_key=%s AND pipeline_name=%s AND fencing_token=%s",
        (context.run_id, context.request_id, first_key, sink, context.fencing_token),
    )
    (first_id,), = cursor.fetchall()
    metrics = dict(asdict(result), evidence_source="sink_commit", first_receipt_id=first_id,
                   statement_count=len(sizes), statement_sizes=sizes)
    table = store.commit_table
    cursor.execute(
        f"INSERT INTO `{table}` (commit_id,run_id,sink_id,request_id,target_table,"
        "fencing_token,write_policy,result) VALUES (%s,%s,%s,%s,%s,%s,%s,%s)",
        (uuid4().hex, context.run_id, sink, context.request_id, target,
         context.fencing_token, policy.value, json.dumps(metrics)),
    )


def _metrics(raw):
    data = json.loads(raw) if isinstance(raw, (str, bytes)) else raw
    if not isinstance(data, dict) or data.get("evidence_source") != "sink_commit" or data.get("ok") is not True:
        raise CommitEvidenceError("缺少真实提交结果")
    for key in ("receipt_reserved_count", "committed_count", "duplicate_count", "failed_count", "warning_count"):
        if type(data.get(key)) is not int or data[key] < 0:
            raise CommitEvidenceError(f"无效计数 {key}")
    n, committed = data["receipt_reserved_count"], data["committed_count"]
    if not n or committed > n or data["failed_count"] or data.get("status") != _status(committed, n):
        raise CommitEvidenceError("提交状态与数量不一致")
    sizes = data.get("statement_sizes")
    if (not isinstance(sizes, list) or type(data.get("statement_count")) is not int
            or len(sizes) != data["statement_count"] or any(type(k) is not int or k < 1 for k in sizes)
            or sum(sizes) != n or type(data.get("first_receipt_id")) is not int):
        raise CommitEvidenceError("提交分段无法核实")
    parts = ("inserted_count", "updated_count", "ignored_count")
    for key in (*parts, "affected_rows"):
        if key not in data or (data[key] is not None and (type(data[key]) is not int or data[key] < 0)):
            raise CommitEvidenceError(f"无效明细 {key}")
    i, u, z = (data[k] for k in parts)
    if data.get("breakdown_ambiguous") is True and i is u is z is None:
        return data
    if (data.get("breakdown_ambiguous") is not False or None in (i, u, z)
            or i + u != committed or committed + z != n):
        raise CommitEvidenceError("提交明细不一致")
    return data


def decode_commit(run, sink, row):
    cid, req, target, token, policy, raw = row
    if (not re.fullmatch("[0-9a-f]{32}", cid) or not req or not target
            or type(token) is not int or token < 0 or policy not in {p.value for p in InsertPolicy}):
        raise CommitEvidenceError("提交身份不完整")
    return dict(_metrics(raw), commit_id=cid, run_id=run, sink_id=sink, request_id=req,
                target_table=target, fencing_token=token, write_policy=policy)


def read_evidence(cursor, receipts, commits, run, sink):
    cursor.execute(
        f"SELECT BINARY request_id,fencing_token,COUNT(*) FROM `{receipts}` "
        "WHERE run_id=%s AND BINARY run_id=%s AND BINARY pipeline_name=%s "
        "GROUP BY BINARY request_id,fencing_token", (run, run, sink),
    )
    expected = {(req.decode("utf-8"), token): n for req, token, n in cursor.fetchall()}
    cursor.execute(
        "SELECT c.commit_id,c.request_id,c.target_table,c.fencing_token,c.write_policy,c.result,r.id "
        f"FROM `{commits}` c LEFT JOIN `{receipts}` r "
        "ON r.id=CAST(JSON_UNQUOTE(JSON_EXTRACT(c.result,'$.first_receipt_id')) AS UNSIGNED) "
        "AND BINARY r.run_id=c.run_id AND BINARY r.pipeline_name=c.sink_id "
        "AND BINARY r.request_id=c.request_id AND r.fencing_token=c.fencing_token "
        "WHERE c.run_id=%s AND c.sink_id=%s AND BINARY c.run_id=%s AND BINARY c.sink_id=%s ORDER BY c.commit_id",
        (run, sink, run, sink),
    )
    result, actual, first_ids = [], Counter(), set()
    while page := cursor.fetchmany(500):
        for *row, first_id in page:
            commit = decode_commit(run, sink, row)
            if first_id != commit["first_receipt_id"] or first_id in first_ids:
                raise CommitEvidenceError("首收据缺失或重复")
            first_ids.add(first_id)
            actual[commit["request_id"], commit["fencing_token"]] += commit["receipt_reserved_count"]
            result.append(commit)
    if actual != expected:
        raise CommitEvidenceError("提交证据与预留收据不一致")
    return result
