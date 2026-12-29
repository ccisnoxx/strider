"""标准收据表的可选续读合同。仅停写升级时显式安装，读端不建表。"""

from collections import Counter
from hashlib import sha256
import json
from uuid import uuid4

from strider.diagnostics import InventoryUnavailable


_TRIGGER_BODY = "UPDATE strider_receipt_epoch SET revision=revision+1 WHERE id=1"
_TRIGGERS = {"strider_receipts_changed": "UPDATE", "strider_receipts_removed": "DELETE"}


def install_receipt_epoch(cursor):
    """只在标准表上执行一次。部分安装不具备续读能力，不覆盖或修复已有对象。"""
    cursor.execute(
        "CREATE TABLE strider_receipt_epoch (id TINYINT PRIMARY KEY, incarnation CHAR(32) NOT NULL, "
        "revision BIGINT UNSIGNED NOT NULL) ENGINE=InnoDB"
    )
    cursor.execute("INSERT INTO strider_receipt_epoch VALUES (1,%s,0)", (uuid4().hex,))
    for name, event in _TRIGGERS.items():
        cursor.execute(f"CREATE TRIGGER {name} AFTER {event} ON strider_sink_receipts FOR EACH ROW {_TRIGGER_BODY}")


def receipt_epoch(cursor):
    """仅对同一 RR 快照有效。必须另核对库、目标、提交内容和全量收据数以发现追加。"""
    cursor.execute(
        "SELECT TRIGGER_NAME,EVENT_MANIPULATION,ACTION_STATEMENT,CREATED FROM information_schema.TRIGGERS "
        "WHERE TRIGGER_SCHEMA=DATABASE() AND EVENT_OBJECT_TABLE='strider_sink_receipts' "
        "AND ACTION_TIMING='AFTER' AND TRIGGER_NAME IN %s ORDER BY TRIGGER_NAME", (tuple(_TRIGGERS),)
    )
    rows = cursor.fetchall()
    if {name: event for name, event, body, _ in rows if body == _TRIGGER_BODY} != _TRIGGERS:
        return None
    cursor.execute("SELECT ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() "
                   "AND TABLE_NAME='strider_receipt_epoch'")
    if cursor.fetchone() != ("InnoDB",):
        return None
    cursor.execute("SELECT incarnation,revision,@@transaction_isolation FROM strider_receipt_epoch WHERE id=1")
    state = cursor.fetchone()
    if not state or state[2] != "REPEATABLE-READ":
        return None
    return [state[0], state[1], *[str(row[3]) for row in rows]]


def _stamp(data):
    return sha256(json.dumps(data, separators=(",", ":"), sort_keys=True).encode()).hexdigest()


class ReceiptProgress:
    """仅用于已核实标准唯一键、提交全集及变更版本的 MySQL 读端。

    各请求的拆批可以交织。位置之前已开始的批次只保留尚欠行数。
    位置之后的批次每轮从原生提交重建，不把收据复制到调度库。
    """

    def __init__(self, commits, *, scope, total, prior=None):
        self.starts = {}
        self.counts = Counter()
        content = sha256()
        for row in commits:
            content.update(_stamp(row).encode())
            first = row["first_receipt_id"]
            key = row["request_id"], row["fencing_token"]
            count = row["receipt_reserved_count"]
            if first in self.starts:
                raise InventoryUnavailable("commit", "duplicate_start")
            self.starts[first] = key, count
            self.counts[key] += count
        if sum(self.counts.values()) != total:
            raise InventoryUnavailable("commit", "receipt_mismatch")
        self.total = total
        self.scope = _stamp([1, scope, total, content.hexdigest()])
        self.after = None
        self.seen = 0
        self.open = {}
        if not isinstance(prior, dict) or prior.get("scope") != self.scope:
            return
        data = {k: v for k, v in prior.items() if k != "stamp"}
        if prior.get("stamp") != _stamp(data):
            return
        try:
            after, seen = data["after"], data["seen"]
            balances = {(r, f): n for r, f, n in data["open"]}
            if (type(after) is not int or type(seen) is not int or not 0 < seen <= min(after, total)
                    or len(balances) != len(data["open"])
                    or any(k not in self.counts or type(n) is not int or n < 1 for k, n in balances.items())
                    or sum(n for start, (_, n) in self.starts.items() if start <= after)
                    != seen + sum(balances.values())):
                return
        except (KeyError, TypeError, ValueError):
            return
        self.after, self.seen, self.open = after, seen, balances

    def consume(self, page):
        for rid, request, fence, item in page:
            if (type(rid) is not int or rid <= (self.after or 0) or not request or not item
                    or type(fence) is not int or fence < 0):
                raise InventoryUnavailable("receipt", "invalid_receipt")
            key = request, fence
            if rid in self.starts:
                expected, n = self.starts[rid]
                if expected != key:
                    raise InventoryUnavailable("commit", "wrong_first_receipt")
                if key in self.open:
                    raise InventoryUnavailable("commit", "overlapping_batch")
                self.open[key] = n
            if key not in self.open:
                raise InventoryUnavailable("commit", "orphan_receipt")
            self.open[key] -= 1
            if self.open[key] == 0:
                del self.open[key]
            self.after = rid
            self.seen += 1
        if self.seen > self.total or (self.seen == self.total and self.open):
            raise InventoryUnavailable("commit", "missing_receipts")

    def checkpoint(self):
        data = dict(scope=self.scope, after=self.after, seen=self.seen,
                    open=[[r, f, n] for (r, f), n in sorted(self.open.items())])
        return dict(data, stamp=_stamp(data))
