"""F11 Redis 请求视图。跨槽只接受监视期相交且终检全部成功的结果。"""

from dataclasses import asdict, dataclass
from functools import partial
from hashlib import sha256
import json
import math
import re

from strider.core.schema_limits import MAX_REQUEST_ID_LENGTH, validate_bounded_identifier
from strider.core.serialization import deserialize_request_v2
from strider.diagnostics import InventoryUnavailable, _primary, queue_inventory
from strider.queue.partition_coordinator import RedisPartitionCoordinator, _parse_route_value
from strider.queue.partitioned import PartitionedQueueBackend
from strider.queue.redis_lease import RedisLeaseQueue, _to_str


@dataclass(frozen=True)
class SeedPrefix:
    generation: str
    dataset: str
    count: int


# 排名只在本次 WATCH 内有效。禁止将页面位置直接用于下一次连接。
_PAGE = """
local start, n = tonumber(ARGV[1]), tonumber(ARGV[2])
local ids = redis.call("ZRANGE", KEYS[1], start, start+n-1, "WITHSCORES")
if #ids ~= 2*n then return {} end
local rows, size = {}, 0
for i=1,#ids,2 do
    local id = ids[i]
    local payload, meta = '', ''
    if KEYS[2] then
        payload = redis.call('HGET', KEYS[2], id)
        meta = redis.call('HGET', KEYS[3], id)
        if not payload or not meta then return {} end
    end
    size = size + #id + #payload + #meta + #ids[i+1]
    if size > 4194304 then break end
    rows[#rows+1] = {id, ids[i+1], payload, meta}
end
return {start, #rows, rows}
"""

_ROUTES = """
local rows = {}
for i,id in ipairs(ARGV) do
    if redis.call('SISMEMBER', KEYS[1], id) == 0 then return {} end
    rows[i] = redis.call('HGET', KEYS[2], id)
    if not rows[i] then return {} end
end
return rows
"""

_SEEDS = """
local rows = {}
for i=tonumber(ARGV[1]),tonumber(ARGV[2]) do
    local raw = redis.call('HGET', KEYS[1], i)
    if not raw or #raw > 2048 then return {} end
    local id = cjson.decode(raw)[1]
    if redis.call('HGET', KEYS[1], 'id:' .. id) ~= tostring(i) then return {} end
    rows[#rows+1] = raw
end
return rows
"""

_QUEUE_KEYS = (
    "ready", "delayed", "processing", "payload", "meta", "lease", "staged", "staged_ts",
    "dead", "uncertain", "uncertain_meta", "acknowledged_epochs", "delivery_receipts",
    "prior_failures", "seed_proofs", "fence", "cooperation", "cooperative_ack_header",
    "cooperative_acks", "run_results",
)
_COMMON = ("completed", "pending_root_acks", "eviction_baseline", "tombstone_evictions")


def _watch(stack, owner, names):
    keys = [getattr(owner, "key_" + name) for name in (*names, *_COMMON)]
    pipe = stack.enter_context(_primary(owner._redis, keys[0]).pipeline(transaction=True))
    pipe.watch(*keys)
    server = pipe.info("server")
    if tuple(map(int, server["redis_version"].split(".")[:3])) < (6, 0, 9):
        raise InventoryUnavailable("queue", "watch_expiry_unsupported")
    return pipe, pipe.client_id(), server["run_id"]


class _Requests:
    def __init__(self, owner, pipe, kind, run, route=None):
        self.owner, self.pipe, self.kind, self.run, self.route = owner, pipe, kind, run, route
        self.keys = [getattr(owner, "key_" + kind)]
        if kind != "completed":
            self.keys.extend([owner.key_payload, owner.key_meta])
        self.count = pipe.zcard(self.keys[0])
        self.last = None
        self.oldest = None

    def fetch(self, offset, limit, expired):
        page = self.pipe.eval(_PAGE, len(self.keys), *self.keys, offset, limit)
        if not page:
            raise InventoryUnavailable("queue", "incomplete_index")
        start, count, raw = page
        if start != offset or count != len(raw) or not raw or count > limit:
            raise InventoryUnavailable("queue", "incomplete_or_oversized_page")
        routes = []
        if expired():
            return None
        if self.route:
            coord, route_pipe, shard = self.route
            routes = route_pipe.eval(_ROUTES, 2, coord.key_active, coord.key_route, *(row[0] for row in raw))
            if expired():
                return None
            if len(routes) != len(raw):
                raise InventoryUnavailable("queue", "incomplete_route")
        rows = []
        for index, (rid, score, body, meta) in enumerate(raw):
            rid, score = _to_str(rid), float(score)
            validate_bounded_identifier(rid, "request_id", MAX_REQUEST_ID_LENGTH)
            if not math.isfinite(score) or (self.last and (score, rid) <= self.last):
                raise InventoryUnavailable("queue", "invalid_order")
            self.last = (score, rid)
            row = dict(kind=self.kind, request_id=rid, score=score, namespace=self.owner.queue_id)
            if self.kind == "completed":
                if self.oldest is None:
                    self.oldest = score
            else:
                payload = _to_str(body)
                request = json.loads(payload)
                deserialize_request_v2(payload, field_encryptor=self.owner.field_encryptor)
                state = json.loads(meta)
                generation = state.get("generation") if isinstance(state, dict) else None
                if (request.get("request_id") != rid or request.get("run_id") != self.run
                        or not isinstance(generation, str) or not generation):
                    raise InventoryUnavailable("queue", "request_identity")
                row.update(payload_sha256=sha256(payload.encode()).hexdigest(), generation=generation)
                if self.route:
                    target, _, stage, epoch = _parse_route_value(_to_str(routes[index]))
                    if target != shard or stage != "P" or epoch <= 0 or epoch != state.get("publish_epoch"):
                        raise InventoryUnavailable("queue", "wrong_route")
                    row["epoch"] = epoch
            rows.append(row)
        return rows


def _seeds(pipe, key, offset, limit, expired):
    proofs = pipe.eval(_SEEDS, 1, key, offset, offset + limit - 1)
    if expired():
        return None
    if len(proofs) != limit:
        raise InventoryUnavailable("queue", "seed_gap")
    rows = []
    for pos, raw in enumerate(proofs, offset):
        rid, identity, digest = json.loads(raw)
        if not all(re.fullmatch("[a-f0-9]{64}", v) for v in (identity, digest)):
            raise InventoryUnavailable("queue", "invalid_seed")
        rows.append(dict(kind="seed", position=pos, request_id=rid, identity=identity, payload_sha256=digest))
    return rows


def redis_snapshot(stack, queue, run, prefix):
    owner = queue.coordinator if isinstance(queue, PartitionedQueueBackend) else queue
    if (not isinstance(owner, (RedisLeaseQueue, RedisPartitionCoordinator))
            or not owner.queue_id.endswith(":" + run) or owner.queue_id == ":" + run):
        raise InventoryUnavailable("queue", "namespace_mismatch")
    watches, parts = [], []
    if isinstance(queue, PartitionedQueueBackend):
        if not isinstance(owner, RedisPartitionCoordinator) or prefix is not None:
            raise InventoryUnavailable("queue", "unsupported_topology")
        watches.append(_watch(stack, owner, ("active", "reserved", "route", "epoch")))
        for number, bands in enumerate(queue._partitions):
            for band, part in bands.items():
                if not isinstance(part, RedisLeaseQueue):
                    raise InventoryUnavailable("queue", "unsupported_shard")
                watches.append(_watch(stack, part, _QUEUE_KEYS))
                parts.append((part, watches[-1][0], (owner, watches[0][0], (number, band))))
    elif isinstance(queue, RedisLeaseQueue):
        watches.append(_watch(stack, owner, _QUEUE_KEYS))
        parts.append((owner, watches[0][0], None))
    else:
        raise InventoryUnavailable("queue", "unsupported_topology")
    stock = queue_inventory(queue)
    pending = stock["ready"] + stock["delayed"]
    if (any(stock[key] for key in ("processing", "staged", "dead", "uncertain"))
            or stock.get("reserved") or stock.get("coordinator_active", pending) != pending):
        raise InventoryUnavailable("queue", "not_quiescent")
    root = watches[0][0]
    ttl = queue.governance.completed_tombstone_ttl_seconds
    evicted = stock.get("tombstone_evictions")
    if not ttl or ttl <= 0 or evicted or (evicted is None and (
        stock["completed"] or root.exists(owner.key_tombstone_evictions, owner.key_eviction_baseline)
        or any(pipe.exists(q.key_fence) for q, pipe, _ in parts)
    )):
        raise InventoryUnavailable("queue", "evicted_or_missing_baseline")
    completed = _Requests(owner, root, "completed", run)
    requests = [_Requests(q, pipe, kind, run, route) for q, pipe, route in parts for kind in ("ready", "delayed")]
    requests.append(completed)
    for kind in ("ready", "delayed", "completed"):
        if sum(p.count for p in requests if p.kind == kind) != stock[kind]:
            raise InventoryUnavailable("queue", "index_changed")
    ranges = [((p.kind, p.owner.queue_id), p.count, p.fetch) for p in requests]
    if prefix is not None:
        key = queue.key_seed_proofs
        header = root.hmget(key, ["generation", "dataset", "count"])
        if (any(x is None for x in header)
                or list(map(_to_str, header)) != [prefix.generation, prefix.dataset, str(prefix.count)]
                or root.hlen(key) != 3 + 2 * prefix.count):
            raise InventoryUnavailable("queue", "seed_prefix_mismatch")
        ranges.append((("seed", queue.queue_id), prefix.count, partial(_seeds, root, key)))

    def verify(expired):
        for pipe, connection, server in watches:
            pipe.multi()
            pipe.client_id()
            pipe.info("server")
            pipe.time()
            current, info, (sec, usec) = pipe.execute()
            # EXEC 已释放 WATCH，跨过期限后绝不能发放可续读游标。
            if expired():
                raise InventoryUnavailable("queue", "deadline_after_exec")
            if current != connection or info["run_id"] != server:
                raise InventoryUnavailable("queue", "connection_changed")
            if pipe is root and completed.oldest is not None and completed.oldest + ttl <= sec + usec / 1e6:
                raise InventoryUnavailable("queue", "expired_tombstone")
        return True

    return (asdict(stock.scope), ttl, evicted), ranges, verify
