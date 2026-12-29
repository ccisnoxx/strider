"""业务 Redis 上的协作组。控制端持有执行资格，组见证到达、投种耗尽及 ACK 封存。"""

from contextlib import contextmanager
from dataclasses import dataclass, field
import time
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Iterable, Mapping
from uuid import uuid4

if TYPE_CHECKING:
    from strider.diagnostics import InventoryScope

from strider.control.models import RunRecord, RunStatus
from strider.control.recovery import CooperationPlan
from strider.core.serialization import DeserializationError, safe_dumps, safe_loads
from strider.queue.redis_lease import COOPERATION_GUARD_LUA, RedisLeaseQueue


# 只有显式 prepare 能初始化。组、投种及 ACK 头同槽、同次建立，单边丢失不得重新配对。
_GROUP = """
local group, seeds = KEYS[1], KEYS[2]
local op, identity, size, total = ARGV[1], ARGV[2], tonumber(ARGV[3]), tonumber(ARGV[4])
if op == 'prepare' and redis.call('EXISTS', group, seeds) == 0 then
    for i = 3, #KEYS do if redis.call('EXISTS', KEYS[i]) == 1 then return nil end end
    local source = string.match(redis.call('INFO', 'server'), 'run_id:([%w]+)')
    if not source then return nil end
    redis.call('HSET', KEYS[3], 'identity', identity, 'generation', ARGV[5], 'dataset', ARGV[6],
               'runtime', ARGV[7], 'size', size, 'total', total, 'source', source,
               'count', 0, 'roots', 0, 'tail', '', 'digest', '', 'seal', '')
    redis.call('HSET', seeds, 'generation', ARGV[5], 'dataset', ARGV[6], 'count', 0)
    redis.call('HSET', group, 'identity', identity, 'generation', ARGV[5], 'dataset', ARGV[6],
               'state', 'open', 'arrivals', 0, 'proposal', '')
end
local gen, dataset, state, arrivals = unpack(redis.call('HMGET', group, 'generation', 'dataset', 'state', 'arrivals'))
local n = tonumber(redis.call('HGET', seeds, 'count'))
if redis.call('HGET', group, 'identity') ~= identity
    or not gen or not dataset or not arrivals or not n or n < 0 or n > total
    or redis.call('HGET', seeds, 'generation') ~= gen or redis.call('HGET', seeds, 'dataset') ~= dataset
    or redis.call('HLEN', seeds) ~= 3 + n * 2 or redis.call('HLEN', group) ~= 6 + 3 * tonumber(arrivals)
    or (state ~= 'open' and state ~= 'seeded' and state ~= 'aborted')
    or (state == 'seeded' and (n ~= total or tonumber(arrivals) ~= size)) then return nil end
if op == 'prepare' and (redis.call('HGET', KEYS[3], 'generation') ~= gen
    or redis.call('HGET', KEYS[3], 'identity') ~= identity
    or redis.call('HGET', KEYS[3], 'dataset') ~= dataset
    or redis.call('HEXISTS', KEYS[3], 'pending') == 1
    or tonumber(redis.call('HGET', KEYS[3], 'count')) ~= redis.call('SCARD', KEYS[4])) then return nil end
if op ~= 'read' and op ~= 'prepare' then
    local field, lease = 'member:' .. ARGV[7], 'until:' .. ARGV[7]
    local prior = redis.call('HGET', group, field)
    if gen ~= ARGV[5] or dataset ~= ARGV[6] or (prior and prior ~= ARGV[8])
        or (not prior and (op ~= 'join' or state ~= 'open')) then return nil end
    if state == 'open' then
        if op == 'abort' then
            state = 'aborted'
            redis.call('HSET', group, 'state', state)
        else
            local t = redis.call('TIME')
            if tonumber(ARGV[9]) <= tonumber(t[1]) + tonumber(t[2]) / 1000000 then return nil end
            if not prior then
                redis.call('HINCRBY', group, 'arrivals', 1)
                redis.call('HSET', group, 'seen:' .. ARGV[7], '')
            end
            if op == 'propose' and ARGV[7] == '1' then
                redis.call('HSET', group, 'proposal', ARGV[10])
            elseif ARGV[7] ~= '1' and ARGV[10] ~= '' and redis.call('HGET', group, 'proposal') == ARGV[10] then
                redis.call('HSET', group, 'seen:' .. ARGV[7], ARGV[10])
            end
            redis.call('HSET', group, field, ARGV[8], lease, ARGV[9])
        end
    end
end
local result = {gen, dataset, state}
local now = redis.call('TIME')
for i=1,size do
    local slot = redis.call('HGET', group, 'member:' .. i)
    if slot and state == 'open' and op ~= 'read' and op ~= 'prepare'
        and (tonumber(redis.call('HGET', group, 'until:' .. i)) or 0) <=
            tonumber(now[1]) + tonumber(now[2]) / 1000000 then return nil end
    result[#result+1] = slot or ''
end
return result
"""

_GATE = COOPERATION_GUARD_LUA + """
local ready = cooperation_ready(KEYS[1], KEYS[2], cjson.decode(ARGV[1]), 3)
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

    def _state(self, operation: str = "read", *args: Any) -> _GroupState | None:
        keys: tuple[str, ...] = self._keys
        if operation == "prepare":
            q = self._queue
            keys += (
                q.key_cooperative_ack_header, q.key_cooperative_acks, q.key_run_results,
                q.key_payload, q.key_meta, q.key_ready, q.key_delayed, q.key_processing, q.key_completed,
                q.key_dead, q.key_uncertain, q.key_staged, q.key_pending_root_acks,
            )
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
            pipe.hmget(group, "generation", "dataset", "identity", "state", "arrivals", "proposal", "member:1")
            pipe.hlen(group)
            pipe.hmget(seeds, "generation", "dataset", "count")
            pipe.hlen(seeds)
            pipe.hmget(header, "generation", "dataset", "identity", "runtime", "size", "total", "source",
                       "count", "roots", "tail", "digest", "seal")
            pipe.hlen(header)
            pipe.exists(queue.key_cooperative_acks, queue.key_run_results, queue.key_fence)
            for key in (group, seeds, header):
                pipe.pttl(key)
            server, info, fields, seed, seed_fields, ack, ack_fields, occupied, *ttls = pipe.execute()
        info, seed, ack = (
            [v.decode() if isinstance(v, bytes) else v for v in row] for row in (info, seed, ack)
        )
        gen, dataset, frozen, state, arrivals, proposal, seeder = info
        if (
            server["run_id"] != source or not gen or not dataset or frozen != identity
            or state != "open" or proposal != "" or seeder is not None
            or not arrivals or not arrivals.isdecimal() or int(arrivals) >= size or fields != 6 + 3 * int(arrivals)
            or seed_fields != 3 or seed != [gen, dataset, "0"]
            or ack_fields != 12 or ack != [
                gen, dataset, identity, plan.runtime_run_id, str(size), str(plan.seed_count), source,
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
            deadline, proposal,
        )
        if not state or (state.state == "aborted" and operation != "abort"):
            raise ValueError("组代次、成员执行身份或屏障已失效")
        return state

    def _gate(
        self, state: _GroupState, *, finish: bool = False, proposal: str = "", deadline: float = 0,
    ) -> tuple[str, tuple[str, ...]]:
        owners = [safe_loads(slot, allow_legacy_literal=False)[0] for slot in state.slots]
        proof = safe_dumps(dict(
            identity=self._identity, generation=state.generation, dataset=state.dataset, slots=state.slots,
            proposal=proposal, deadline=deadline,
        ))
        keys = (self._keys[0], *(key for key in owners if key))
        while True:
            ready = self._client.eval(
                _GATE, 1 + len(keys), *self._keys, *keys[1:], proof, self.plan.seed_count if finish else "",
            )
            if ready == 1:
                return proof, keys
            if ready != -1:
                raise ValueError("成员未到齐或执行资格已过期")
            # 仅异库成员需要在本次提议后再次查权。Lua 按原授权绝对期限终止等待。
            time.sleep(0.02)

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
        seals = set()
        minimum = 0
        for member, slot in zip(self.plan.members, state.slots):
            r = by_id[member]
            receipt = r.terminal_receipt or {}
            try:
                execution = safe_loads(slot, allow_legacy_literal=False)
            except DeserializationError:
                return None
            if (
                not isinstance(execution, list) or len(execution) != 2 or not isinstance(execution[0], str)
                or slot != safe_dumps([execution[0], _stamp(r)])
                or not r.request_digest or not r.cooperation_attempt or not r.cooperation_control_source
                or r.cooperation != self.plan
                or r.spider_name != self.entry or self.plan.identity(r.spider_name, r.parameters) != self._identity
                or r.seed_generation != state.generation or r.seed_dataset != state.dataset
                or not r.seed_complete or r.seed_cursor != self.plan.seed_count or r.seed_intent is not None
                or r.status != RunStatus.SUCCEEDED or r.exit_code != 0 or not r.exit_proof
                or not r.can_finalize_exit(0) or receipt.get("owner_epoch") != r.owner_epoch
                or receipt.get("status") != "succeeded" or receipt.get("exit_code") != 0
            ):
                return None
            result = receipt.get("run_result")
            if not isinstance(result, dict) or not isinstance(result.get("cooperation_seal"), str):
                return None
            if "succeeded" in result:
                reported = result["succeeded"]
                if type(reported) is not int or reported < 0:
                    return None
                # 成员可能观察到同一成功。只用于发现矛盾，不能累加或替代 ACK。
                minimum = max(minimum, reported)
            seals.add(result["cooperation_seal"])
        from strider.diagnostics import queue_inventory

        if len(seals) != 1:
            return None
        inventory = queue_inventory(self._queue, expected_cooperation_seal=expected_cooperation_seal)
        if (
            "cooperative_acks" in inventory.missing or inventory.scope.index_generation != state.generation
            or inventory.require("cooperative_acks") < minimum
            or inventory.scope.runtime_run_id != self.plan.runtime_run_id
            or not inventory.scope.cooperation_seal or inventory.scope.cooperation_seal not in seals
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
