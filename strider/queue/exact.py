"""F11 Redis 请求视图。跨槽只接受监视期相交且终检全部成功的结果。"""

from contextlib import ExitStack
from dataclasses import asdict, dataclass
from functools import partial
from hashlib import sha1, sha256
import json
import math
import re

from redis.exceptions import WatchError

from strider.core.exceptions import RecoveryRejectedError
from strider.core.schema_limits import MAX_REQUEST_ID_LENGTH, validate_bounded_identifier
from strider.core.serialization import deserialize_request_v2
from strider.diagnostics import InventoryUnavailable, _primary, _watched_recovery_inventory, queue_inventory
from strider.queue.partition_coordinator import RedisPartitionCoordinator, _parse_route_value
from strider.queue.partitioned import PartitionedQueueBackend
from strider.queue.redis_lease import REDIS_SOURCE_LUA, RedisLeaseQueue, WatchedCommit, _to_str, recovery_pipeline


@dataclass(frozen=True)
class SeedPrefix:
    generation: str
    dataset: str
    count: int


@dataclass(frozen=True)
class _RecoveryPrefix(SeedPrefix):
    fence: str | None


# 排名只在本次 WATCH 内有效。禁止将页面位置直接用于下一次连接。
_PAGE = """
local start, n = tonumber(ARGV[1]), tonumber(ARGV[2])
local ids = redis.call("ZRANGE", KEYS[1], start, start+n-1, "WITHSCORES")
if #ids ~= 2*n then return {} end
local rows, size = {}, 0
for i=1,#ids,2 do
    local id = ids[i]
    local payload, meta = '', ''
    if KEYS[3] then
        payload = redis.call('HGET', KEYS[2], id)
        meta = redis.call('HGET', KEYS[3], id)
        if not payload or not meta then return {} end
    elseif KEYS[2] then
        payload = redis.call('HGET', KEYS[2], 'output:' .. id) or ''
        if payload ~= '' then
            meta = redis.call('HGET', KEYS[2], payload)
            if not meta then return {} end
        end
    end
    size = size + #id + #payload + #meta + #ids[i+1]
    if size > 4194304 then break end
    rows[#rows+1] = {id, ids[i+1], payload, meta}
end
return {start, #rows, rows}
"""

# 完成页已核对墓碑 → 指针 → 结果。反向检查不能靠 HLEN，结果中还包含失败和其他运行。
# WATCH 覆盖整次扫描，重复返回同一字段不影响逐项判断。游标仅在本视图内续用。
_CHECK_OUTPUTS = """
local page = redis.call('HSCAN', KEYS[1], ARGV[1], 'COUNT', 128)
local prefix = ARGV[2]
for i=1,#page[2],2 do
    local field, value = page[2][i], page[2][i+1]
    if string.sub(field, 1, 7) == 'output:' then
        if not redis.call('ZSCORE', KEYS[2], string.sub(field, 8)) then return false end
    elseif string.sub(field, 1, #prefix) == prefix then
        local result = cjson.decode(value)
        if result.state == 'succeeded' then
            local split = string.find(field, ':', #prefix+1, true)
            if not split or redis.call('HGET', KEYS[1], 'output:' .. string.sub(field, split+1)) ~= field then
                return false
            end
        end
    end
end
return page[1]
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
    "prior_failures", "seed_proofs", "seed_owner", "fence", "cooperation", "cooperative_ack_header",
    "cooperative_acks", "run_results",
)
_COMMON = ("completed", "pending_root_acks", "eviction_baseline", "tombstone_evictions")


def _primary_id(server, replication):
    if replication.get("role") != "master" or not replication.get("master_replid"):
        raise InventoryUnavailable("queue", "primary_unavailable")
    return server["run_id"], replication["master_replid"]


def _watch(stack, owner, names, *, transaction=True):
    keys = [getattr(owner, "key_" + name) for name in (*names, *_COMMON)]
    pipe = stack.enter_context(_primary(owner._redis, keys[0]).pipeline() if transaction else
                               recovery_pipeline(owner._redis, keys[0], transaction=False))
    # 先确定读视图所属的主库和连接。WATCH 之后重连不能把新连接登记为原连接。
    connection = pipe.immediate_execute_command("CLIENT ID")
    server = pipe.immediate_execute_command("INFO", "server")
    if tuple(map(int, server["redis_version"].split(".")[:3])) < (6, 0, 9):
        raise InventoryUnavailable("queue", "watch_expiry_unsupported")
    primary = _primary_id(server, pipe.immediate_execute_command("INFO", "replication"))
    if transaction:
        pipe.watch(*keys)
        return pipe, connection, primary
    # 从首次监视到封存或换代，始终使用同一主库、连接编号和逻辑库。
    client_id, database = owner._check_recovery_db(pipe)
    if client_id != connection:
        raise InventoryUnavailable("queue", "connection_changed")
    watched = WatchedCommit(connection, ":".join(primary), database)
    watched.extend(pipe, *keys)
    return pipe, watched, primary


def send_checks(stack, queue, extra_keys):
    """单队列发送需要两次独立 EXEC。两条 WATCH 均从取证前开始，避免中途续接。"""
    if not isinstance(queue, RedisLeaseQueue):
        raise InventoryUnavailable("queue", "unsupported_topology")
    watches = [_watch(stack, queue, _QUEUE_KEYS) for _ in range(2)]
    for pipe, _, _ in watches:
        if extra_keys:
            pipe.watch(*extra_keys)
    oldest = watches[0][0].zrange(queue.key_completed, 0, 0, withscores=True)
    ttl = queue.governance.completed_tombstone_ttl_seconds

    def check():
        pipe, connection, server = watches.pop()
        pipe.multi()
        pipe.client_id()
        pipe.info("server")
        pipe.info("replication")
        pipe.time()
        current, info, replication, (sec, usec) = pipe.execute()
        if current != connection or _primary_id(info, replication) != server:
            raise InventoryUnavailable("queue", "connection_changed")
        if oldest and oldest[0][1] + ttl <= sec + usec / 1e6:
            raise InventoryUnavailable("queue", "expired_tombstone")
        return bool(watches)

    return check


def _output(owner, run, rid, score, ref, raw):
    prefix = f"{len(run.encode())}:{run}:"
    generation, _, request = ref[len(prefix):].partition(":")
    outcome = json.loads(raw)
    proof = outcome["output"]
    version, scope, runtime, kind, digest, counts = json.loads(proof["plan"])
    fences = proof["fences"]
    if (not ref.startswith(prefix) or not generation or rid != request
            or generation != proof["generation"] or proof["request_id"] != rid
            or outcome["state"] != "succeeded" or not outcome["lease_token"]
            or float(proof["score"]) != score or type(version) is not int or version != 1
            or not scope or scope != owner.output_scope or runtime != run
            or kind not in ("routed", "empty", "validation_skipped")
            or not isinstance(digest, str) or (kind == "routed" and not digest)
            or not isinstance(counts, dict) or (kind == "routed") != bool(counts)
            or any(not k or type(n) is not int or n < 1 for k, n in counts.items())
            or not isinstance(fences, list) or not fences
            or any(type(f) is not int or f < 1 for f in fences) or fences != sorted(set(fences))):
        raise InventoryUnavailable("queue", "output_mismatch")
    # 绑定成功的尝试，不将原始租约带出视图。旧封存缺此字段，比较时保守拒绝。
    token = outcome["lease_token"]
    if not isinstance(token, str):
        raise InventoryUnavailable("queue", "output_mismatch")
    return dict(generation=generation, output=proof, attempt_digest=sha256(token.encode()).hexdigest())


class _Requests:
    def __init__(self, owner, pipe, kind, run, route=None, *, recovery=False):
        self.recovery = recovery
        self.owner, self.pipe, self.kind, self.run, self.route = owner, pipe, kind, run, route
        self.required = False
        self.keys = [getattr(owner, "key_" + kind)]
        if kind != "completed":
            self.keys.extend([owner.key_payload, owner.key_meta])
        elif isinstance(owner, RedisLeaseQueue):
            self.keys.append(owner.key_run_results)
            self.required = pipe.get(owner.key_eviction_baseline) in ("1:output:v1", b"1:output:v1")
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
                if bool(body) != self.required:
                    raise InventoryUnavailable("queue", "output_mismatch")
                if body:
                    row.update(_output(self.owner, self.run, rid, score, _to_str(body), meta))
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
                if "output" in state:
                    raise InventoryUnavailable("queue", "output_pending")
                row.update(payload_sha256=sha256(payload.encode()).hexdigest(), generation=generation)
                if self.recovery:
                    row["meta_sha256"] = sha256(_to_str(meta).encode()).hexdigest()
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


def redis_snapshot(stack, queue, run, prefix, recovery_watch=None):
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
        watches.append(recovery_watch if recovery_watch is not None else _watch(stack, owner, _QUEUE_KEYS))
        parts.append((owner, watches[0][0], None))
    else:
        raise InventoryUnavailable("queue", "unsupported_topology")
    if recovery_watch is not None:
        stock = _watched_recovery_inventory(queue, recovery_watch[0], recovery_watch[2][0])
    else:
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
    recovery = isinstance(prefix, _RecoveryPrefix)
    requests = [
        _Requests(q, pipe, kind, run, route, recovery=recovery)
        for q, pipe, route in parts for kind in ("ready", "delayed")
    ]
    requests.append(completed)
    for kind in ("ready", "delayed", "completed"):
        if sum(p.count for p in requests if p.kind == kind) != stock[kind]:
            raise InventoryUnavailable("queue", "index_changed")
    ranges = [((p.kind, p.owner.queue_id), p.count, p.fetch) for p in requests]
    evidence = None
    if prefix is not None:
        key = queue.key_seed_proofs
        *header, binding, digest = root.hmget(key, ["generation", "dataset", "count", "binding", "prefix"])
        cursor = root.hget(key, "witness_cursor")
        if cursor is not None and (binding is None or not re.fullmatch("[0-9a-f]{32}", _to_str(cursor))):
            raise InventoryUnavailable("queue", "seed_binding_mismatch")
        stamp = root.get(queue.key_seed_owner)
        if stamp is not None or binding is not None or digest is not None:
            if (not stamp or stamp != binding or digest is None or root.pttl(queue.key_seed_owner) != -1
                    or not re.fullmatch("[0-9a-f]{40}" if prefix.count else "", _to_str(digest))):
                raise InventoryUnavailable("queue", "seed_binding_mismatch")
            evidence = (sha256(_to_str(stamp).encode()).hexdigest(), _to_str(digest))
        if (any(x is None for x in header) or root.pttl(key) != -1
                or list(map(_to_str, header)) != [prefix.generation, prefix.dataset, str(prefix.count)]
                or root.hlen(key) != (5 if evidence else 3) + int(cursor is not None) + 2 * prefix.count):
            raise InventoryUnavailable("queue", "seed_prefix_mismatch")
        fetch_seeds = partial(_seeds, root, key)
        if evidence:
            confirmed = ""

            def checked_seeds(offset, limit, expired):
                nonlocal confirmed
                page = fetch_seeds(offset, limit, expired)
                if page is None:
                    return None
                for row in page:
                    confirmed = sha1((confirmed + row["identity"]).encode(), usedforsecurity=False).hexdigest()
                if offset + limit == prefix.count and confirmed != evidence[1]:
                    raise InventoryUnavailable("queue", "seed_digest_mismatch")
                return page

            ranges.append((("seed", queue.queue_id), prefix.count, checked_seeds))
        else:
            ranges.append((("seed", queue.queue_id), prefix.count, fetch_seeds))

    output_cursor = "0" if completed.required else None

    def verify(expired):
        nonlocal output_cursor
        while output_cursor is not None:
            if expired():
                return False
            cursor = root.eval(_CHECK_OUTPUTS, 2, owner.key_run_results, owner.key_completed,
                               output_cursor, f"{len(run.encode())}:{run}:")
            if cursor is None or not completed.count:
                raise InventoryUnavailable("queue", "output_mismatch")
            output_cursor = None if cursor in ("0", b"0") else cursor
        if expired():
            return False
        if recovery_watch is not None:
            # 恢复调用方在绑定或撤销时才可释放监视，临时摘要不能在此处对外返回。
            if root.client_id() != recovery_watch[1].client_id:
                raise InventoryUnavailable("queue", "connection_changed")
            return True
        for pipe, connection, server in watches:
            pipe.multi()
            pipe.client_id()
            pipe.info("server")
            pipe.info("replication")
            pipe.time()
            current, info, replication, (sec, usec) = pipe.execute()
            # EXEC 已释放 WATCH，跨过期限后绝不能发放可续读游标。
            if expired():
                raise InventoryUnavailable("queue", "deadline_after_exec")
            if current != connection or _primary_id(info, replication) != server:
                raise InventoryUnavailable("queue", "connection_changed")
            if pipe is root and completed.oldest is not None and completed.oldest + ttl <= sec + usec / 1e6:
                raise InventoryUnavailable("queue", "expired_tombstone")
        return True

    scope = asdict(stock.scope)
    if recovery:
        # 允许经核实的一致副本接续。进程和主库身份在单次读取内固定，授权另由绑定 CAS 核对。
        if not evidence and prefix.count:
            raise InventoryUnavailable("queue", "seed_binding_mismatch")
        scope["sources"] = tuple((s.namespace, s.db) for s in stock.scope.sources)
        scope["seed_prefix_digest"] = evidence[1] if evidence else ""
        if cursor is not None:
            scope["witness_cursor"] = _to_str(cursor)
    elif evidence:
        scope["seed_binding"] = (evidence, watches[0][2])
    return (scope, ttl, evicted), ranges, verify


# 终检与撤销/绑定同一次 EVAL。WATCH 不能检测复制历史翻转或逻辑墓碑到点。
_RECOVERY_COMMIT = REDIS_SOURCE_LUA + """
local deadline = tonumber(ARGV[#ARGV])
local now = redis.call('TIME')
if redis_primary() ~= ARGV[#ARGV-1]
    or (deadline > 0 and deadline <= tonumber(now[1]) + tonumber(now[2]) / 1000000) then
    return -1
end
"""


def recovery_seal(
    queue, runtime, generation, dataset, count, *, owner, digest, pending_owner="", intent=None,
    expected=None, command=None, revalidate=None, before_commit=None, freeze=False, expected_cursor=None, owner_key=None,
    expected_primary=None,
):
    """冻结静止队列，或在同一个监视区间内重验库外封存并原子绑定后继。"""
    from strider.exact_view import ReadBudget, _exact_view

    try:
        with ExitStack() as stack:
            watch = _watch(stack, queue, _QUEUE_KEYS, transaction=False)
            pipe, watched, _ = watch
            if expected_primary is not None and watched.primary != expected_primary:
                raise RecoveryRejectedError("查证独立性后业务主库发生变化")
            oldest = pipe.zrange(queue.key_completed, 0, 0, withscores=True)
            deadline = oldest[0][1] + queue.governance.completed_tombstone_ttl_seconds if oldest else 0
            stamp, prefix_hash, size, witnessed = pipe.hmget(
                queue.key_seed_proofs, ["binding", "prefix", "count", "witness_cursor"],
            )
            if expected_cursor is not None and _to_str(witnessed or "") != expected_cursor:
                raise RecoveryRejectedError("见证与业务队列写入进度不一致")
            if intent and _to_str(size) == str(count + 1):
                count += 1
                digest = sha1((digest + intent).encode(), usedforsecurity=False).hexdigest()
            # 首代换代未送达时只有空的三字段证据头，允许在同一 WATCH 内唯一地封为 !pending。
            if (freeze and pending_owner and not owner and not count and not intent
                    and stamp is None and prefix_hash is None):
                stamp, prefix_hash = "", ""
            if (stamp is None or _to_str(stamp).removeprefix("!") not in (owner, pending_owner)
                    or _to_str(prefix_hash) != digest or _to_str(size) != str(count)):
                raise RecoveryRejectedError("前序与业务库执行身份或投种摘要不符")
            fence = pipe.get(queue.key_fence)
            if fence is not None and (not re.fullmatch("[1-9][0-9]*", _to_str(fence))
                                      or pipe.pttl(queue.key_fence) != -1):
                raise RecoveryRejectedError("队列领取序号无效")
            prefix = _RecoveryPrefix(generation, dataset, count, None if fence is None else _to_str(fence))
            with _exact_view(runtime, queue=queue, seed_prefix=prefix, expected_seal=expected, recovery_watch=watch) as view:
                cursor = None
                while True:
                    page = view.read(cursor, budget=ReadBudget())
                    if page.complete:
                        break
                    if page.reason and not page.rows:
                        raise InventoryUnavailable("queue", "incomplete_recovery_view")
                    cursor = page.cursor
            observed = _to_str(stamp)
            if owner_key:
                watched.extend(pipe, owner_key)
            if revalidate is not None:
                revalidate(page.seal, observed, pipe)
            if freeze:
                # 前序已释放，封存完成后旧授予不能再写。也封住上代仍可能迟到的换代 CAS。
                command = queue._revoke_recovery_command(pending_owner or owner, owner, observed)
            # 从第一项证据到最终命令共用一次 WATCH。仅 EXEC 证明库存没有改变。
            script, *args = command if command is not None else ("return 1", 0)
            call = (_RECOVERY_COMMIT + script, *args, watched.primary, deadline)
            if command is not None and not freeze:
                assert before_commit is not None
            result = queue._execute_binding(pipe, watched, *call, before_commit=before_commit)
            if result == -1 or (freeze and result != 1):
                raise RecoveryRejectedError("核验期间主库、完成墓碑或授权已改变")
            if freeze:
                return page.seal, "!" + (pending_owner or owner)
            if command is None:
                return page.seal, observed
            return result
    except (InventoryUnavailable, WatchError) as exc:
        raise RecoveryRejectedError("恢复队列与冻结检查点不一致或不可核实") from exc
