"""业务 Redis 上的协作组。控制端持有执行资格，组见证到达、投种耗尽及 ACK 封存。"""

from contextlib import contextmanager
from dataclasses import dataclass, field
import time
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Callable, Iterable, Mapping
from uuid import uuid4

if TYPE_CHECKING:
    from strider.diagnostics import InventoryScope

from strider.control.models import RunRecord, RunStatus
from strider.control.recovery import CooperationPlan, RecoveryRejectedError
from strider.core.serialization import DeserializationError, safe_dumps, safe_loads
from strider.queue.redis_lease import COOPERATION_GUARD_LUA, RedisLeaseQueue, control_indexes


# 只有显式 prepare 能初始化。组、投种及 ACK 头同槽、同次建立，单边丢失不得重新配对。
_GROUP = COOPERATION_GUARD_LUA + """
local group, seeds = KEYS[1], KEYS[2]
local op, identity, size, total = ARGV[1], ARGV[2], tonumber(ARGV[3]), tonumber(ARGV[4])
if op == 'prepare' and redis.call('EXISTS', group, seeds) == 0 then
    for i = 3, #KEYS do if redis.call('EXISTS', KEYS[i]) == 1 then return nil end end
    local source = redis_primary()
    if not source or source == '' then return nil end
    redis.call('HSET', KEYS[3], 'identity', identity, 'generation', ARGV[5], 'dataset', ARGV[6],
               'runtime', ARGV[7], 'size', size, 'total', total, 'source', source,
               'count', 0, 'roots', 0, 'tail', '', 'digest', '', 'seal', '')
    redis.call('HSET', seeds, 'generation', ARGV[5], 'dataset', ARGV[6], 'count', 0)
    redis.call('HSET', group, 'identity', identity, 'generation', ARGV[5], 'dataset', ARGV[6],
               'state', 'open', 'arrivals', 0, 'proposal', '')
end
local h = ack_header(group, KEYS[3], KEYS[4], seeds, true)
if not h or h.identity ~= identity or h.size ~= size or h.total ~= ARGV[4]
    or (op == 'prepare' and h.runtime ~= ARGV[7]) then return nil end
local gen, dataset, state = h.generation, h.dataset, h.state
-- Lua 返回 nil 不会撤销前面的 HSET。先检查旧名单，包括续期者自己的旧期限。
local result = {gen, dataset, state}
local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
local updating = op ~= 'read' and op ~= 'prepare' and state == 'open'
local present = 0
for i=1,size do
    local slot = redis.call('HGET', group, 'member:' .. i)
    if slot then
        present = present + 1
        local expiry = tonumber(redis.call('HGET', group, 'until:' .. i))
        if slot == '' or not expiry or redis.call('HEXISTS', group, 'seen:' .. i) == 0
            or (updating and op ~= 'abort' and expiry <= now) then return nil end
    end
    result[#result+1] = slot or ''
end
if present ~= h.arrivals then return nil end
if op ~= 'read' and op ~= 'prepare' then
    local field, lease = 'member:' .. ARGV[7], 'until:' .. ARGV[7]
    local index = 3 + tonumber(ARGV[7])
    local prior = result[index]
    if gen ~= ARGV[5] or dataset ~= ARGV[6] or not prior or (prior ~= '' and prior ~= ARGV[8]) then return nil end
    -- 加入回包可能丢失，取消只撤销已记录的原成员。尚未加入时无事可做。
    if prior == '' and op == 'abort' then return result end
    if prior == '' and (op ~= 'join' or state ~= 'open') then return nil end
    -- 异库成员的旧响应不能为回退后的组重新投票。取消仍可使原代停止。
    if op ~= 'abort' and not cooperation_source(h.source, not KEYS[5]) then return nil end
    if updating or (op == 'abort' and state == 'seeded' and h.seal == '') then
        if op == 'abort' then
            result[3] = 'aborted'
            redis.call('HSET', group, 'state', 'aborted')
        else
            if tonumber(ARGV[9]) <= now then return nil end
            local key, member = unpack(cjson.decode(ARGV[8]))
            if key ~= '' and (key ~= KEYS[5] or not active_cooperation_member(key, KEYS[6], KEYS[7], member, h, now)) then
                return nil
            end
            if prior == '' then
                redis.call('HINCRBY', group, 'arrivals', 1)
                redis.call('HSET', group, 'seen:' .. ARGV[7], '')
            end
            if op == 'propose' and ARGV[7] == '1' then
                redis.call('HSET', group, 'proposal', ARGV[10])
            elseif ARGV[7] ~= '1' and ARGV[10] ~= '' and redis.call('HGET', group, 'proposal') == ARGV[10] then
                redis.call('HSET', group, 'seen:' .. ARGV[7], ARGV[10])
            end
            -- 并行保活与投种的较早查权结果不能缩短已更新的授权。
            if prior == '' or tonumber(ARGV[9]) > tonumber(redis.call('HGET', group, lease)) then
                redis.call('HSET', group, field, ARGV[8], lease, ARGV[9])
            end
            result[index] = ARGV[8]
        end
    end
end
return result
"""

_GATE = COOPERATION_GUARD_LUA + """
local ready = cooperation_ready(KEYS[1], KEYS[2], cjson.decode(ARGV[1]), 5, ARGV[3] == '1')
if ready == nil then return -1 end
if not ready then return 0 end
if ARGV[2] ~= '' then
    if redis.call('HGET', KEYS[2], 'count') ~= ARGV[2]
        or redis.call('HLEN', KEYS[2]) ~= 3 + 2 * tonumber(ARGV[2]) then return 0 end
    redis.call('HSET', KEYS[1], 'state', 'seeded')
end
return 1
"""


@dataclass(frozen=True)
class CooperationInventory:
    counts: Mapping[str, int]
    scope: "InventoryScope"
    missing: Mapping[str, str]


@dataclass(frozen=True)
class CooperationSettlement:
    succeeded: int
    cooperation_seal: str
    inventory: CooperationInventory | None = field(default=None, compare=False, repr=False)
    dataset: str = field(default="", compare=False)


@dataclass(frozen=True)
class _GroupState:
    generation: str
    dataset: str
    state: str
    slots: tuple[str, ...]

    @property
    def has_remote_consumers(self) -> bool:
        return any(not safe_loads(slot, allow_legacy_literal=False)[0] for slot in self.slots[1:])


def _stamp(record: RunRecord) -> list[Any]:
    return [
        record.run_id, record.cooperation_attempt, record.request_digest, record.owner_epoch,
        record.host_id, record.supervisor_id, record.execution_ref, record.cooperation_control_source,
    ]


def cooperative_delivery_complete(result: dict[str, Any]) -> bool:
    """成员发出封存回执和组读取回执使用同一交付判据。旧回执可省略零计数。"""
    if (result.get("delivery_status") != "complete" or result.get("execution_status", "succeeded") != "succeeded"
            or result.get("shutdown_incomplete", False) is not False or result.get("missing_evidence")):
        return False
    for key in ("pending_events", "failed_events", "dead", "uncertain", "source_failed"):
        value = result.get(key, 0)
        if type(value) is not int or value != 0:
            return False
    succeeded = result.get("succeeded", 0)
    return type(succeeded) is int and succeeded >= 0


class RedisCooperation:
    def __init__(self, client: Any, entry: str, plan: CooperationPlan, parameters: dict[str, Any]):
        if not isinstance(entry, str) or not entry or not isinstance(parameters, dict):
            raise ValueError("无效的协作入口或参数")
        if not isinstance(plan, CooperationPlan):
            raise ValueError("缺少协作计划")
        self.plan = plan
        self.entry = entry
        self.namespace = f"{entry}:{plan.runtime_run_id}"
        self._identity = plan.identity(entry, parameters)
        self._client = client
        self._queue = RedisLeaseQueue(self.namespace, redis_client=client)
        self._keys = (self._queue.key_cooperation, self._queue.key_seed_proofs)

    def _state(self, operation: str = "read", *args: Any, owner_key: str | None = None) -> _GroupState | None:
        q = self._queue
        keys: tuple[str, ...] = (*self._keys, q.key_cooperative_ack_header, q.key_cooperative_acks)
        if owner_key:
            keys += (owner_key, *control_indexes(owner_key)[:2])
        if operation == "prepare":
            keys += q._seed_initialization_keys()
        result = self._client.eval(
            _GROUP, len(keys), *keys, operation, self._identity, len(self.plan.members),
            self.plan.seed_count, *args,
        )
        if not result:
            return None
        generation, dataset, state, *slots = [x.decode() if isinstance(x, bytes) else x for x in result]
        return _GroupState(generation, dataset, state, tuple(slots))

    def prepare(self) -> None:
        """冻结一次组身份，重入不改变资格、进度或终态。"""
        if self._state("prepare", uuid4().hex, uuid4().hex, self.plan.runtime_run_id) is None:
            raise ValueError("协作身份冲突或原队列证据不完整")

    def verify_prepared(self, *, source: str) -> None:
        """仅核实 seeder 到达前的开放屏障。跨读复用需由调用方在 exact_view 内完成。"""
        queue, plan, identity = self._queue, self.plan, self._identity
        group, seeds, header = queue.key_cooperation, queue.key_seed_proofs, queue.key_cooperative_ack_header
        size = len(plan.members)
        with self._client.pipeline() as pipe:
            pipe.info("server")
            pipe.info("replication")
            pipe.hmget(group, "generation", "dataset", "identity", "state", "arrivals", "proposal", "member:1")
            pipe.hlen(group)
            pipe.hmget(seeds, "generation", "dataset", "count")
            pipe.hlen(seeds)
            pipe.hmget(header, "generation", "dataset", "identity", "runtime", "size", "total", "source",
                       "count", "roots", "tail", "digest", "seal")
            pipe.hlen(header)
            pipe.exists(queue.key_cooperative_acks, *queue._seed_initialization_keys())
            for key in (group, seeds, header):
                pipe.pttl(key)
            server, replication, info, fields, seed, seed_fields, ack, ack_fields, occupied, *ttls = pipe.execute()
        info, seed, ack = (
            [v.decode() if isinstance(v, bytes) else v for v in row] for row in (info, seed, ack)
        )
        gen, dataset, frozen, state, arrivals, proposal, seeder = info
        if (
            server["run_id"] != source or replication.get("role") != "master" or not replication.get("master_replid")
            or not gen or not dataset or frozen != identity
            or state != "open" or proposal != "" or seeder is not None
            or not arrivals or not arrivals.isdecimal() or int(arrivals) >= size or fields != 6 + 3 * int(arrivals)
            or seed_fields != 3 or seed != [gen, dataset, "0"]
            or ack_fields != 12 or ack != [
                gen, dataset, identity, plan.runtime_run_id, str(size), str(plan.seed_count), source + ":" + replication["master_replid"],
                "0", "0", "", "", "",
            ]
            or occupied or ttls != [-1, -1, -1]
        ):
            raise ValueError("协作组准备证据不完整")

    def _grant(self, record: RunRecord, owner_key: str | None, deadline: float) -> str:
        return safe_dumps(dict(
            identity=self._identity, generation=record.seed_generation, dataset=record.seed_dataset,
            index=self.plan.members.index(record.run_id) + 1,
            slot=safe_dumps([owner_key or "", _stamp(record)]), deadline=deadline,
        ))

    def _proposal(self) -> str:
        value = self._client.hget(self._keys[0], "proposal") or ""
        return value.decode() if isinstance(value, bytes) else value

    def _member(
        self, operation: str, record: RunRecord, owner_key: str | None, deadline: float, proposal: str = "",
    ) -> _GroupState:
        state = self._state(
            operation, record.seed_generation, record.seed_dataset,
            self.plan.members.index(record.run_id) + 1, safe_dumps([owner_key or "", _stamp(record)]),
            deadline, proposal, owner_key=owner_key,
        )
        if not state or (state.state == "aborted" and operation != "abort"):
            raise RecoveryRejectedError("组代次、成员执行身份或屏障已失效")
        return state

    def _gate(
        self, state: _GroupState, *, finish: bool = False, proposal: str = "", deadline: float = 0,
        consumer: bool = False, revalidate: Callable[[], RunRecord] | None = None,
    ) -> tuple[str, tuple[str, ...]]:
        owners = [safe_loads(slot, allow_legacy_literal=False)[0] for slot in state.slots]
        proof = safe_dumps(dict(
            identity=self._identity, generation=state.generation, dataset=state.dataset, slots=state.slots,
            proposal=proposal, deadline=deadline, total=self.plan.seed_count,
        ))
        keys = (self._keys[0], self._queue.key_cooperative_ack_header, self._queue.key_cooperative_acks,
                *(item for key in owners if key for item in (key, *control_indexes(key)[:2])))
        while True:
            # 等待异库确认期间控制端可能发出 STOP。重查执行权，不延长原提议的截止时间。
            if revalidate:
                revalidate()
            ready = self._client.eval(
                _GATE, 1 + len(keys), *self._keys, *keys[1:], proof, self.plan.seed_count if finish else "", int(consumer),
            )
            if ready == 1:
                return proof, keys
            if ready != -1:
                raise RecoveryRejectedError("成员未到齐或执行资格已过期")
            # 仅异库成员需要在本次提议后再次查权。Lua 按原授权绝对期限终止等待。
            time.sleep(0.02)

    def _member_result(
        self, r: RunRecord, state: _GroupState, slot: str,
    ) -> tuple[str, int] | None:
        try:
            execution = safe_loads(slot, allow_legacy_literal=False)
        except DeserializationError:
            return None
        if (
            not isinstance(execution, list) or len(execution) != 2 or not isinstance(execution[0], str)
            or slot != safe_dumps([execution[0], _stamp(r)])
            or not r.request_digest or not r.cooperation_attempt or not r.cooperation_control_source
            or r.cooperation != self.plan or r.spider_name != self.entry
            or self.plan.identity(r.spider_name, r.parameters) != self._identity
            or r.seed_generation != state.generation or r.seed_dataset != state.dataset
            or r.seed_complete is not True or type(r.seed_cursor) is not int or r.seed_cursor != self.plan.seed_count
            or type(r.seed_verified) is not int or r.seed_verified != r.seed_cursor or r.seed_intent is not None
            or r.status != RunStatus.SUCCEEDED or r.owner_lease_expires_at is not None
            or r.exit_code != 0 or not r.exit_proof or not r.can_finalize_exit(0)
        ):
            return None
        receipt = r.terminal_receipt
        if (
            not isinstance(receipt, dict) or type(receipt.get("owner_epoch")) is not int
            or receipt["owner_epoch"] != r.owner_epoch or receipt.get("status") != "succeeded"
            or type(receipt.get("exit_code")) is not int or receipt["exit_code"] != 0
        ):
            return None
        result = receipt.get("run_result")
        if not isinstance(result, dict) or not cooperative_delivery_complete(result):
            return None
        seal = result.get("cooperation_seal")
        if not isinstance(seal, str) or not seal:
            return None
        return seal, result.get("succeeded", 0)

    def settle(
        self, records: Iterable[RunRecord], *, expected_cooperation_seal: str | None = None,
    ) -> CooperationSettlement | None:
        """只读核验同组、同代执行事实。缺少独立 ACK 时，包括空种子组也保持未决。"""
        rows = list(records)
        if len(rows) != len(self.plan.members) or any(not isinstance(r, RunRecord) for r in rows):
            return None
        by_id = {r.run_id: r for r in rows}
        if set(by_id) != set(self.plan.members):
            return None
        state = self._state()
        if not state or state.state != "seeded":
            return None
        seal = None
        minimum = 0
        for member, slot in zip(self.plan.members, state.slots):
            result = self._member_result(by_id[member], state, slot)
            if result is None or (seal is not None and result[0] != seal):
                return None
            seal, reported = result
            # 成员可能观察到同一成功。只用于发现矛盾，不能累加或替代 ACK。
            minimum = max(minimum, reported)
        from strider.diagnostics import queue_inventory

        inventory = queue_inventory(self._queue, expected_cooperation_seal=expected_cooperation_seal)
        if (
            "cooperative_acks" in inventory.missing or inventory.scope.index_generation != state.generation
            or inventory.require("cooperative_acks") < minimum
            or inventory.scope.runtime_run_id != self.plan.runtime_run_id
            or not seal or inventory.scope.cooperation_seal != seal
        ):
            return None
        frozen = CooperationInventory(
            MappingProxyType(dict(inventory)), inventory.scope, MappingProxyType(dict(inventory.missing))
        )
        return CooperationSettlement(
            inventory.require("cooperative_acks"), inventory.scope.cooperation_seal, frozen, state.dataset
        )

    @contextmanager
    def settlement_view(self, records, *, expected_cooperation_seal):
        """只在本次读取区间复用已核验的队列库存。退出时 EXEC 成功才可消费结果。"""
        from strider.diagnostics import queue_inventory_guard

        with queue_inventory_guard(self._queue):
            yield self.settle(records, expected_cooperation_seal=expected_cooperation_seal)
