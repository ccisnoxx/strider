"""Redis 任务源。领取、续租与结算在同槽脚本中完成。"""

import json
import math
import uuid
import warnings
from collections.abc import Iterable, Mapping
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

from strider.core.runtime_config import RedisConfig
from strider.core.schema_limits import (
    MAX_CLAIM_OWNER_LENGTH,
    MAX_ERROR_MESSAGE_LENGTH,
    MAX_TASK_ID_LENGTH,
    validate_bounded_identifier,
)
from strider.core.serialization import safe_dumps, safe_loads
from strider.core.task_dispatch import RedisTaskDispatchStore, _extract_redis_slot_prefix
from strider.core.task_identity import redis_task_key
from strider.core.task_source import TaskRecord, TaskSource, _RoundAdvance
from strider.utils.log import log
from strider.utils.redact import redact_exception, redact_text


_REDIS_TASK_ADD_LUA = """
local pending_key = KEYS[1]
local payloads_key = KEYS[2]
local seed_key = KEYS[3]
local sealed = redis.call('GET', KEYS[4])
local next_batch = sealed and sealed == redis.call('GET', KEYS[5])

local score = tonumber(ARGV[1]) or 0
local retain_seed = tonumber(ARGV[2]) or 0
local entries = cjson.decode(ARGV[3])

-- 先核对整个输入块。Redis 脚本返回错误不会回滚已经完成的命令。
if not next_batch then
    for i, item in ipairs(entries) do
        local tid = item[1]
        local leased = redis.call('ZSCORE', KEYS[6], tid)
        local retry = redis.call('ZSCORE', pending_key, tid)
            and redis.call('HEXISTS', KEYS[9], tid) == 1
        if leased or retry then
            if redis.call('HGET', payloads_key, tid) ~= item[2] then return -i end
            item.skip = true
        end
    end
elseif retain_seed ~= 1 then
    return redis.error_reply('Task batch is sealed; next-batch staging requires retain_seed')
end

local added = 0
for _, item in ipairs(entries) do
    if not item.skip then
        local tid, payload = item[1], item[2]
        if not next_batch then
            -- 主动重新添加终态任务时只替换库存，保留原运行的结算回执。
            local replaced = redis.call('ZREM', KEYS[7], tid) + redis.call('HDEL', KEYS[8], tid)
            if replaced > 0 then redis.call('HDEL', KEYS[9], tid) end
            redis.call('HSET', payloads_key, tid, payload)
            local inserted = redis.call('ZADD', pending_key, score, tid)
            -- 不保留种子时 done 可先于派发收据淘汰，新准入不能根据 done 是否存在推断身份。
            if replaced > 0 or (inserted == 1 and retain_seed == 0) then
                redis.call('HSET', KEYS[10], tid, ARGV[4])
            end
            added = added + inserted
        end
        if retain_seed == 1 then
            local n = redis.call('HSET', seed_key, tid, cjson.encode({payload = payload, score = score}))
            if next_batch then added = added + n end
        end
    end
end
return added
"""

_REDIS_TASK_CLAIM_LUA = """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local pending_key = KEYS[1]
local payloads_key = KEYS[2]
local leased_key = KEYS[3]
local meta_key = KEYS[4]
local attempt_key = KEYS[5]
local epoch_key = KEYS[6] or ''

local limit = tonumber(ARGV[1]) or 0
local token_prefix = ARGV[2]
local owner_id = ARGV[3]
local lease_seconds = tonumber(ARGV[4]) or 300
local expected_epoch = tonumber(ARGV[5])
if expected_epoch == nil then
    expected_epoch = -1
end

if limit <= 0 then
    return {}
end

local cur_epoch = 0
if epoch_key ~= '' then
    cur_epoch = tonumber(redis.call('GET', epoch_key)) or 0
end
if expected_epoch >= 0 and cur_epoch ~= expected_epoch then
    return {}
end

local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
local expires_at = now + lease_seconds

local popped = redis.call('ZPOPMIN', pending_key, limit)
local out = {}
local seq = 0
for i = 1, #popped, 2 do
    seq = seq + 1
    local member = popped[i]
    local score = tonumber(popped[i + 1]) or 0
    local payload = redis.call('HGET', payloads_key, member)
    local tid = member
    if not payload then
        -- Legacy raw JSON member pushed directly into pending ZSET
        tid = 'leg_' .. token_prefix .. '_' .. tostring(seq)
        payload = member
        redis.call('HSET', payloads_key, tid, payload)
    end
    local attempt = tonumber(redis.call('HINCRBY', attempt_key, tid, 1))
    local claim_token = token_prefix .. ':' .. tostring(attempt) .. ':' .. tostring(seq)
    redis.call('ZADD', leased_key, expires_at, tid)
    redis.call('HSET', meta_key, tid, cjson.encode({
        claim_token = claim_token,
        owner = owner_id,
        unbatched = expected_epoch < 0,
        attempt = attempt,
        claimed_at = now,
        expires_at = expires_at,
        score = score,
        batch_epoch = cur_epoch,
    }))
    table.insert(out, tid)
    table.insert(out, payload)
    table.insert(out, claim_token)
    table.insert(out, tostring(attempt))
    table.insert(out, tostring(now))
    table.insert(out, tostring(expires_at))
    table.insert(out, redis.call('HGET', KEYS[7], tid) or '')
end
return out
"""

_REDIS_TASK_RENEW_LUA = """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local leased_key = KEYS[1]
local meta_key = KEYS[2]
local epoch_key = KEYS[3] or ''

local tid = ARGV[1]
local claim_token = ARGV[2]
local lease_seconds = tonumber(ARGV[3]) or 300
local expected_epoch = tonumber(ARGV[4])
if expected_epoch == nil then
    expected_epoch = -1
end

if not claim_token or claim_token == '' then
    return 0
end
if expected_epoch >= 0 and epoch_key ~= '' then
    local cur_epoch = tonumber(redis.call('GET', epoch_key)) or 0
    if cur_epoch ~= expected_epoch then
        return 0
    end
end
if not redis.call('ZSCORE', leased_key, tid) then
    return 0
end
local meta_raw = redis.call('HGET', meta_key, tid)
if not meta_raw then
    return 0
end
local meta = cjson.decode(meta_raw)
if meta.claim_token ~= claim_token then
    return 0
end
if expected_epoch >= 0 and tonumber(meta.batch_epoch or expected_epoch) ~= expected_epoch then
    return 0
end
local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
local expires_at = now + lease_seconds
meta.expires_at = expires_at
redis.call('ZADD', leased_key, expires_at, tid)
redis.call('HSET', meta_key, tid, cjson.encode(meta))
return 1
"""

_REDIS_RUN_RESULT_LUA = """
local function settle(results, meta, tid, outcome)
    -- Pre-upgrade leases have an owner but no unbatched flag.
    if not meta or not meta.owner or meta.unbatched == false then return end
    local field = 'task:' .. meta.owner .. string.char(0) .. tid
    local previous = redis.call('HGET', results, field)
    if previous == outcome then return end
    if previous then
        redis.call('HINCRBY', results, previous .. ':' .. meta.owner, -1)
    end
    redis.call('HSET', results, field, outcome)
    redis.call('HINCRBY', results, outcome .. ':' .. meta.owner, 1)
end
"""

_REDIS_TASK_ACK_LUA = _REDIS_RUN_RESULT_LUA + """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local leased_key = KEYS[1]
local meta_key = KEYS[2]
local done_key = KEYS[3]
local payloads_key = KEYS[4]
local seed_key = KEYS[5]
local dead_key = KEYS[6]
local pending_key = KEYS[7]
local attempt_key = KEYS[8]
local epoch_key = KEYS[9] or ''

local tid = ARGV[1]
local claim_token = ARGV[2] or ''
local allow_unguarded = tonumber(ARGV[3]) or 0
local retain_seed = tonumber(ARGV[4]) or 0
local done_ttl = tonumber(ARGV[5]) or 0
local max_done = tonumber(ARGV[6]) or 0
local expected_epoch = tonumber(ARGV[7])
if expected_epoch == nil then
    expected_epoch = -1
end

if expected_epoch >= 0 and epoch_key ~= '' then
    local cur_epoch = tonumber(redis.call('GET', epoch_key)) or 0
    if cur_epoch ~= expected_epoch then
        return 0
    end
end
if not redis.call('ZSCORE', leased_key, tid) then
    return 0
end
local meta_raw = redis.call('HGET', meta_key, tid)
local meta = meta_raw and cjson.decode(meta_raw)
if allow_unguarded ~= 1 then
    if claim_token == '' or not meta_raw then
        return 0
    end
    if meta.claim_token ~= claim_token then
        return 0
    end
    if expected_epoch >= 0 and tonumber(meta.batch_epoch or expected_epoch) ~= expected_epoch then
        return 0
    end
elseif claim_token ~= '' and meta_raw then
    if meta.claim_token ~= claim_token then
        return 0
    end
    if expected_epoch >= 0 and tonumber(meta.batch_epoch or expected_epoch) ~= expected_epoch then
        return 0
    end
end

local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

redis.call('ZREM', leased_key, tid)
redis.call('HDEL', meta_key, tid)
redis.call('HDEL', attempt_key, tid)
redis.call('HDEL', KEYS[11], tid)
redis.call('ZADD', done_key, now, tid)
settle(KEYS[10], meta, tid, 'ok')

if retain_seed ~= 1 then
    local function maybe_purge_payload(candidate_id)
        if not redis.call('ZSCORE', pending_key, candidate_id)
            and not redis.call('ZSCORE', leased_key, candidate_id)
            and redis.call('HEXISTS', dead_key, candidate_id) == 0
            and redis.call('HEXISTS', seed_key, candidate_id) == 0 then
            redis.call('HDEL', payloads_key, candidate_id)
        end
    end
    if done_ttl > 0 then
        local expired = redis.call('ZRANGEBYSCORE', done_key, '-inf', now - done_ttl, 'LIMIT', 0, 200)
        for _, eid in ipairs(expired) do
            redis.call('ZREM', done_key, eid)
            maybe_purge_payload(eid)
        end
    end
    if max_done > 0 then
        local total_done = tonumber(redis.call('ZCARD', done_key)) or 0
        if total_done > max_done then
            local excess = total_done - max_done
            local oldest = redis.call('ZRANGE', done_key, 0, excess - 1)
            for _, oid in ipairs(oldest) do
                redis.call('ZREM', done_key, oid)
                maybe_purge_payload(oid)
            end
        end
    end
end
return 1
"""

_REDIS_TASK_NACK_LUA = _REDIS_RUN_RESULT_LUA + """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local pending_key = KEYS[1]
local leased_key = KEYS[2]
local meta_key = KEYS[3]
local dead_key = KEYS[4]
local payloads_key = KEYS[5]
local attempt_key = KEYS[6]
local epoch_key = KEYS[7] or ''

local tid = ARGV[1]
local claim_token = ARGV[2] or ''
local permanent = tonumber(ARGV[3]) or 0
local err_msg = ARGV[4] or ''
local max_attempts = tonumber(ARGV[5]) or 0
local allow_unguarded = tonumber(ARGV[6]) or 0
local expected_epoch = tonumber(ARGV[7])
if expected_epoch == nil then
    expected_epoch = -1
end

if expected_epoch >= 0 and epoch_key ~= '' then
    local cur_epoch = tonumber(redis.call('GET', epoch_key)) or 0
    if cur_epoch ~= expected_epoch then
        return 0
    end
end
if not redis.call('ZSCORE', leased_key, tid) then
    return 0
end
local meta_raw = redis.call('HGET', meta_key, tid)
local meta = nil
if meta_raw then
    meta = cjson.decode(meta_raw)
end
if allow_unguarded ~= 1 then
    if claim_token == '' or not meta or meta.claim_token ~= claim_token then
        return 0
    end
    if expected_epoch >= 0 and tonumber(meta.batch_epoch or expected_epoch) ~= expected_epoch then
        return 0
    end
elseif claim_token ~= '' and meta and meta.claim_token ~= claim_token then
    return 0
end

if ARGV[11] and ARGV[11] ~= '' then
    local raw = redis.call('HGET', KEYS[9], ARGV[11])
    if not raw then return 0 end
    local disp = cjson.decode(raw)
    if disp.task_id ~= tid or disp.claim_token ~= claim_token or
        (disp.status ~= 'STAGED' and disp.status ~= 'PUBLISHING') then return 0 end
end
local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
local score = (meta and tonumber(meta.score)) or 0
local attempt = (meta and tonumber(meta.attempt)) or tonumber(redis.call('HGET', attempt_key, tid)) or 1

redis.call('ZREM', leased_key, tid)
redis.call('HDEL', meta_key, tid)

if ARGV[10] == '1' then
    redis.call('HSET', attempt_key, tid, math.max(0, attempt - 1))
    redis.call('ZADD', pending_key, score, tid)
    return 1
end
if permanent == 1 or (max_attempts > 0 and attempt >= max_attempts) then
    settle(KEYS[8], meta, tid, 'fail')
    local payload = redis.call('HGET', payloads_key, tid) or ''
    redis.call('HSET', dead_key, tid, cjson.encode({
        payload = payload,
        attempts = attempt,
        last_error = err_msg,
        failed_at = now,
        score = score,
    }))
    return 2
end

if KEYS[9] then
    local previous = tonumber(redis.call('HGET', KEYS[9], ARGV[8])) or 0
    if previous < tonumber(ARGV[9]) then
        redis.call('HSET', KEYS[9], ARGV[8], ARGV[9])
    end
end
redis.call('ZADD', pending_key, score, tid)
return 1
"""

_REDIS_TASK_REAP_LUA = _REDIS_RUN_RESULT_LUA + """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local pending_key = KEYS[1]
local leased_key = KEYS[2]
local meta_key = KEYS[3]
local dead_key = KEYS[4]
local payloads_key = KEYS[5]
local attempt_key = KEYS[6]

local limit = tonumber(ARGV[1]) or 100
local max_attempts = tonumber(ARGV[2]) or 0

if limit <= 0 then
    return {0, 0}
end

local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
local expired = redis.call('ZRANGEBYSCORE', leased_key, '-inf', now, 'LIMIT', 0, limit)
local requeued = 0
local dead = 0

for _, tid in ipairs(expired) do
    local meta_raw = redis.call('HGET', meta_key, tid)
    local meta = meta_raw and cjson.decode(meta_raw) or nil
    local score = (meta and tonumber(meta.score)) or 0
    local attempt = (meta and tonumber(meta.attempt)) or tonumber(redis.call('HGET', attempt_key, tid)) or 1
    redis.call('ZREM', leased_key, tid)
    redis.call('HDEL', meta_key, tid)
    if max_attempts > 0 and attempt >= max_attempts then
        local payload = redis.call('HGET', payloads_key, tid) or ''
        redis.call('HSET', dead_key, tid, cjson.encode({
            payload = payload,
            attempts = attempt,
            last_error = 'task lease expired and max_attempts exhausted',
            failed_at = now,
            score = score,
        }))
        settle(KEYS[7], meta, tid, 'fail')
        if ARGV[3] == '' or (meta and meta.owner == ARGV[3]) then
            dead = dead + 1
        end
    else
        redis.call('ZADD', pending_key, score, tid)
        requeued = requeued + 1
    end
end
return {requeued, dead}
"""

_REDIS_TASK_RESET_BATCH_LUA = """
local pending_key = KEYS[1]
local payloads_key = KEYS[2]
local leased_key = KEYS[3]
local meta_key = KEYS[4]
local done_key = KEYS[5]
local dead_key = KEYS[6]
local attempt_key = KEYS[7]
local seed_key = KEYS[8]
local epoch_key = KEYS[9] or ''

local requested_epoch = tonumber(ARGV[1])
local cur_epoch = tonumber(redis.call('GET', epoch_key)) or 0
local target_epoch = requested_epoch >= 0 and requested_epoch or (cur_epoch + 1)
if target_epoch <= cur_epoch then return 0 end

-- 在切换代次和清空旧库存前完成所有可能失败的种子解码。
local seeds = redis.call('HGETALL', seed_key)
for i = 2, #seeds, 2 do
    local seed = cjson.decode(seeds[i])
    local score = tonumber(seed.score or 0)
    if type(seed.payload) ~= 'string' or not score or score ~= score or math.abs(score) == math.huge then
        return redis.error_reply('Invalid batch seed')
    end
    seed.score = score
    seeds[i] = seed
end
redis.call('DEL', pending_key, payloads_key, leased_key, meta_key, done_key, dead_key, attempt_key, KEYS[10])
for i = 1, #seeds, 2 do
    local tid, seed = seeds[i], seeds[i + 1]
    redis.call('HSET', payloads_key, tid, seed.payload)
    redis.call('ZADD', pending_key, seed.score, tid)
end
redis.call('SET', epoch_key, tostring(target_epoch))
return #seeds / 2
"""


class RedisTaskSource(TaskSource):
    """
    Redis Cluster-safe 5-state TaskSource powered by atomic Lua scripts and Redis server TIME.

    States (all co-located in the same Redis Cluster hash-tag slot):
    - pending ZSET (`task_key`): ready task_ids
    - payloads HASH: durable task_id -> JSON payload
    - leased ZSET + meta HASH: active leases scored by server-time expires_at + claim_token fencing
    - done ZSET: completed task_ids (bounded by TTL/max_done_entries when retain_seed=False)
    - dead HASH: permanently failed task entries
    - attempt HASH: per-task claim attempt counter
    - seed HASH (optional, enabled via retain_seed=True for BatchSpider): canonical batch seed set
    """

    def __init__(
        self,
        task_key: str,
        *,
        redis_client: Optional[Any] = None,
        redis_config: Optional[RedisConfig] = None,
        lease_seconds: float = 300.0,
        max_attempts: int = 3,
        owner_id: Optional[str] = None,
        retain_seed: bool = False,
        done_ttl_seconds: float = 86400.0,
        max_done_entries: int = 100_000,
    ):
        import redis

        self._task_key = str(task_key)
        slot_prefix = _extract_redis_slot_prefix(self._task_key)
        self._slot_prefix = slot_prefix
        self._zset_key = self._task_key
        self._payloads_key = f"{slot_prefix}:{self._task_key}:payloads"
        self._leased_key = f"{slot_prefix}:{self._task_key}:leased"
        # Alias for backward observability references
        self._proc_key = self._leased_key
        self._meta_key = f"{slot_prefix}:{self._task_key}:meta"
        self._done_key = f"{slot_prefix}:{self._task_key}:done"
        self._dead_key = f"{slot_prefix}:{self._task_key}:dead"
        self._attempt_key = f"{slot_prefix}:{self._task_key}:attempt"
        self._seed_key = f"{slot_prefix}:{self._task_key}:seed"
        self._admissions_key = f"{slot_prefix}:{self._task_key}:admissions"
        self._epoch_key = f"{slot_prefix}:{self._task_key}:batch_epoch"
        self._sealed_key = f"{slot_prefix}:{self._task_key}:sealed_epoch"
        # Only final, token-fenced transitions contribute. Retries and explicit
        # requeues do not. The done ZSET can expire before a long run drains.
        self._results_key = f"{slot_prefix}:{self._task_key}:run_counts"

        self._lease_seconds = max(0.05, float(lease_seconds))
        self._max_attempts = max(1, int(max_attempts))
        self._owner_id = validate_bounded_identifier(
            owner_id or f"redis_{uuid.uuid4().hex[:12]}",
            "claim_owner",
            MAX_CLAIM_OWNER_LENGTH,
        )
        self._retain_seed = bool(retain_seed)
        self._done_ttl_seconds = max(0.0, float(done_ttl_seconds))
        self._max_done_entries = max(0, int(max_done_entries))

        self._owns_client = redis_client is None
        if redis_client is not None:
            self._redis = redis_client
        elif redis_config is not None:
            if redis_config.url:
                self._redis = redis.Redis.from_url(redis_config.url, decode_responses=True)
            else:
                self._redis = redis.Redis(
                    host=redis_config.host,
                    port=redis_config.port,
                    db=redis_config.db,
                    password=redis_config.password,
                    decode_responses=True,
                )
        else:
            raise ValueError("RedisTaskSource requires explicit redis_client or redis_config")

        self._script_add = self._redis.register_script(_REDIS_TASK_ADD_LUA)
        self._script_claim = self._redis.register_script(_REDIS_TASK_CLAIM_LUA)
        self._script_renew = self._redis.register_script(_REDIS_TASK_RENEW_LUA)
        self._script_ack = self._redis.register_script(_REDIS_TASK_ACK_LUA)
        self._script_nack = self._redis.register_script(_REDIS_TASK_NACK_LUA)
        self._script_reap = self._redis.register_script(_REDIS_TASK_REAP_LUA)
        self._script_reset_batch = self._redis.register_script(_REDIS_TASK_RESET_BATCH_LUA)

    @property
    def retain_seed(self) -> bool:
        return self._retain_seed

    def current_batch_epoch(self) -> int:
        raw = self._redis.get(self._epoch_key)
        return int(raw) if raw is not None else 0

    def _claim_attempt(self, task_id: str, lease_token: str) -> int:
        raw = self._redis.hget(self._meta_key, task_id)
        if not raw:
            return 0
        meta = json.loads(raw)
        return int(meta["attempt"]) if meta["claim_token"] == lease_token else 0

    def get_task_lease_state(
        self, task_id: str
    ) -> Optional[Tuple[int, str, Optional[int]]]:
        # 结算依据必须来自同一时刻，不能把接管前的租约和接管后的令牌拼接起来。
        state, token, epoch = self._redis.eval(
            """
            local tid = ARGV[1]
            local epoch = redis.call('GET', KEYS[3]) or '0'
            if redis.call('ZSCORE', KEYS[1], tid) then
                local raw = redis.call('HGET', KEYS[2], tid)
                local meta = raw and cjson.decode(raw)
                if not meta or type(meta.claim_token) ~= 'string' or meta.claim_token == '' then
                    return redis.error_reply('Missing task claim token')
                end
                return {2, meta.claim_token, epoch}
            end
            if redis.call('HEXISTS', KEYS[5], tid) == 1 then return {-1, '', epoch} end
            if redis.call('ZSCORE', KEYS[6], tid) then return {1, '', epoch} end
            if redis.call('ZSCORE', KEYS[4], tid) then return {0, '', epoch} end
            return {false, '', epoch}
            """,
            6, self._leased_key, self._meta_key, self._epoch_key, self._zset_key,
            self._dead_key, self._done_key, str(task_id),
        )
        if state is None:
            return None
        return int(state), token.decode() if isinstance(token, bytes) else token, int(epoch)

    def add_tasks(self, tasks: Iterable[Mapping[str, Any]], *, score: float = 0.0) -> int:
        entries: List[Tuple[str, str]] = []
        for task in tasks:
            task_dict = dict(task)
            payload = safe_dumps(task_dict)
            raw_id = task_dict.get("id")
            if raw_id is not None and str(raw_id).strip():
                tid = str(raw_id)
            else:
                tid = redis_task_key(payload, stable=False)
            validate_bounded_identifier(tid, "task_id", MAX_TASK_ID_LENGTH)
            entries.append((tid, payload))
        if not entries:
            return 0

        score_val = float(score)
        if not math.isfinite(score_val):
            raise ValueError("Task score must be finite")
        added = 0
        chunk_size = 500
        for start in range(0, len(entries), chunk_size):
            batch = [[tid, payload] for tid, payload in entries[start : start + chunk_size]]
            res = self._script_add(
                keys=[self._zset_key, self._payloads_key, self._seed_key,
                      self._sealed_key, self._epoch_key, self._leased_key, self._done_key,
                      self._dead_key, self._attempt_key, self._admissions_key],
                args=[
                    score_val,
                    1 if self._retain_seed else 0,
                    json.dumps(batch, separators=(",", ":")), uuid.uuid4().hex,
                ],
            )
            if int(res) < 0:
                tid = batch[-int(res) - 1][0]
                raise ValueError(f"任务 {tid!r} 已领取或等待重试，不能替换输入")
            added += int(res)
        return added

    def claim_tasks(
        self,
        limit: int = 100,
        *,
        batch_id: Optional[str] = None,
        batch_epoch: Optional[int] = None,
        owner_id: str = "",
        lease_seconds: Optional[float] = None,
    ) -> List[TaskRecord]:
        cap = max(0, int(limit))
        if cap == 0:
            return []
        eff_lease = max(
            0.05, float(lease_seconds if lease_seconds is not None else self._lease_seconds)
        )
        eff_owner = validate_bounded_identifier(
            owner_id or self._owner_id, "claim_owner", MAX_CLAIM_OWNER_LENGTH
        )
        token_prefix = uuid.uuid4().hex[:16]
        expected_epoch_arg = int(batch_epoch) if batch_epoch is not None else -1
        raw = self._script_claim(
            keys=[
                self._zset_key,
                self._payloads_key,
                self._leased_key,
                self._meta_key,
                self._attempt_key,
                self._epoch_key,
                self._admissions_key,
            ],
            args=[cap, token_prefix, eff_owner, eff_lease, expected_epoch_arg],
        )
        records: List[TaskRecord] = []
        for idx in range(0, len(raw), 7):
            tid = raw[idx].decode("utf-8") if isinstance(raw[idx], bytes) else str(raw[idx])
            payload = (
                raw[idx + 1].decode("utf-8")
                if isinstance(raw[idx + 1], bytes)
                else str(raw[idx + 1])
            )
            claim_token = (
                raw[idx + 2].decode("utf-8")
                if isinstance(raw[idx + 2], bytes)
                else str(raw[idx + 2])
            )
            attempt = int(raw[idx + 3])
            claimed_at = float(raw[idx + 4])
            expires_at = float(raw[idx + 5])
            try:
                parsed = safe_loads(payload, allow_legacy_literal=True)
            except Exception as exc:
                log.error(
                    "RedisTaskSource failed parsing task_id=%s; routing to dead-letter: %s",
                    tid,
                    redact_exception(exc),
                )
                self.nack_task(
                    tid,
                    lease_token=claim_token,
                    permanent=True,
                    error=redact_exception(exc),
                    batch_epoch=batch_epoch,
                )
                continue
            data = dict(parsed) if isinstance(parsed, Mapping) else {"value": parsed}
            data.setdefault("id", tid)
            pname = data.get("parser_name")
            stable_key = redis_task_key(payload, stable=True)
            admission = raw[idx + 6]
            if admission:
                stable_key += ":" + (admission.decode() if isinstance(admission, bytes) else admission)
            records.append(
                TaskRecord(
                    task_id=tid,
                    data=data,
                    parser_name=str(pname) if pname else None,
                    lease_token=claim_token,
                    attempt=attempt,
                    stable_key=stable_key,
                    claim_owner=eff_owner,
                    claimed_at=claimed_at,
                    lease_expires_at=expires_at,
                    batch_id=batch_id,
                    batch_epoch=int(batch_epoch) if batch_epoch is not None else None,
                )
            )
        return records

    def renew_task(
        self,
        task_id: str,
        *,
        lease_token: str,
        lease_seconds: Optional[float] = None,
        batch_epoch: Optional[int] = None,
    ) -> bool:
        if not lease_token:
            return False
        eff_lease = max(
            0.05, float(lease_seconds if lease_seconds is not None else self._lease_seconds)
        )
        expected_epoch_arg = int(batch_epoch) if batch_epoch is not None else -1
        res = self._script_renew(
            keys=[self._leased_key, self._meta_key, self._epoch_key],
            args=[str(task_id), str(lease_token), eff_lease, expected_epoch_arg],
        )
        return int(res or 0) == 1

    def ack_task(
        self,
        task_id: str,
        *,
        lease_token: str = "",
        allow_unguarded: bool = False,
        batch_epoch: Optional[int] = None,
    ) -> bool:
        if not lease_token:
            if not allow_unguarded:
                return False
            warnings.warn(
                "RedisTaskSource.ack_task() called without lease_token under allow_unguarded=True; "
                "pass lease_token explicitly (planned for removal in 1.0.0).",
                DeprecationWarning,
                stacklevel=2,
            )
        expected_epoch_arg = int(batch_epoch) if batch_epoch is not None else -1
        res = self._script_ack(
            keys=[
                self._leased_key,
                self._meta_key,
                self._done_key,
                self._payloads_key,
                self._seed_key,
                self._dead_key,
                self._zset_key,
                self._attempt_key,
                self._epoch_key,
                self._results_key,
                self._admissions_key,
            ],
            args=[
                str(task_id),
                str(lease_token or ""),
                1 if allow_unguarded else 0,
                1 if self._retain_seed else 0,
                self._done_ttl_seconds,
                self._max_done_entries,
                expected_epoch_arg,
            ],
        )
        return int(res or 0) == 1

    def nack_task(
        self,
        task_id: str,
        *,
        lease_token: str = "",
        error: str = "",
        permanent: bool = False,
        allow_unguarded: bool = False,
        batch_epoch: Optional[int] = None,
        _advance: Optional[_RoundAdvance] = None,
        _return_claim: bool = False,
        _return_dispatch: Optional[Tuple[RedisTaskDispatchStore, str]] = None,
    ) -> bool:
        if not lease_token:
            if not allow_unguarded:
                return False
            warnings.warn(
                "RedisTaskSource.nack_task() called without lease_token under allow_unguarded=True; "
                "pass lease_token explicitly (planned for removal in 1.0.0).",
                DeprecationWarning,
                stacklevel=2,
            )
        cleaned_err = redact_text(error, max_len=MAX_ERROR_MESSAGE_LENGTH) if error else ""
        expected_epoch_arg = int(batch_epoch) if batch_epoch is not None else -1
        extra_keys, round_args = [], []
        return_id = ""
        if _return_dispatch is not None:
            store, return_id = _return_dispatch
            extra_keys = [store._dispatches_key]
        elif _advance:
            assert isinstance(_advance.store, RedisTaskDispatchStore)
            key, scope, target = _advance.store.requeue_target(_advance.dispatch)
            extra_keys = [key]
            round_args = [scope, target]
        res = self._script_nack(
            keys=[
                self._zset_key,
                self._leased_key,
                self._meta_key,
                self._dead_key,
                self._payloads_key,
                self._attempt_key,
                self._epoch_key,
                self._results_key,
                *extra_keys,
            ],
            args=[
                str(task_id),
                str(lease_token or ""),
                1 if permanent else 0,
                cleaned_err,
                self._max_attempts,
                1 if allow_unguarded else 0,
                expected_epoch_arg,
                *(round_args or ["", 0]),
                int(_return_claim), return_id,
            ],
        )
        return int(res or 0) in (1, 2)

    def reap_expired_tasks(self, *, limit: int = 100, report_owner: str = "") -> Tuple[int, int]:
        cap = max(0, int(limit))
        if cap == 0:
            return 0, 0
        res = self._script_reap(
            keys=[
                self._zset_key,
                self._leased_key,
                self._meta_key,
                self._dead_key,
                self._payloads_key,
                self._attempt_key,
                self._results_key,
            ],
            args=[cap, self._max_attempts, report_owner],
        )
        if not res or len(res) < 2:
            return 0, 0
        return int(res[0] or 0), int(res[1] or 0)

    def reset_for_new_batch(self, *, batch_epoch: Optional[int] = None) -> int:
        if not self._retain_seed:
            raise RuntimeError(
                "RedisTaskSource.reset_for_new_batch() requires retain_seed=True so seed tasks "
                "are durably preserved across batches."
            )
        req_epoch = int(batch_epoch) if batch_epoch is not None else -1
        res = self._script_reset_batch(
            keys=[
                self._zset_key,
                self._payloads_key,
                self._leased_key,
                self._meta_key,
                self._done_key,
                self._dead_key,
                self._attempt_key,
                self._seed_key,
                self._epoch_key,
                self._admissions_key,
            ],
            args=[req_epoch],
        )
        return int(res)

    def seal_batch(self, batch_epoch: int) -> Dict[str, int]:
        return self._batch_counts(batch_epoch, seal=True)

    def task_counts(self, *, batch_epoch: Optional[int] = None) -> Dict[str, int]:
        return self._batch_counts(batch_epoch, seal=False)

    def _batch_counts(self, batch_epoch: Optional[int], *, seal: bool) -> Dict[str, int]:
        # 核对代次、读取库存和可选封批共用一个原子快照。
        vals = self._redis.eval(
            """
            local epoch = redis.call('GET', KEYS[1]) or '0'
            if ARGV[1] ~= '' and epoch ~= ARGV[1] then return {0, 0, 0, 0, 0} end
            local todo = redis.call('ZCARD', KEYS[3])
            local doing = redis.call('ZCARD', KEYS[4])
            local done = redis.call('ZCARD', KEYS[5])
            local dead = redis.call('HLEN', KEYS[6])
            local total = redis.call('HLEN', KEYS[7])
            if ARGV[2] == '1' and todo == 0 and doing == 0 then
                redis.call('SET', KEYS[2], epoch)
            end
            return {todo, doing, done, dead, total}
            """,
            7, self._epoch_key, self._sealed_key, self._zset_key, self._leased_key,
            self._done_key, self._dead_key, self._payloads_key,
            "" if batch_epoch is None else int(batch_epoch), int(seal),
        )
        return self._counts_from_values(vals)

    def has_run_receipts(self, owner_id: str, task_ids: Set[str]) -> bool:
        fields = [f"task:{owner_id}\0{tid}" for tid in task_ids]
        return all(
            all(self._redis.hmget(self._results_key, fields[i:i + 256]))
            for i in range(0, len(fields), 256)
        )

    def run_counts(self, owner_id: str) -> Dict[str, int]:
        ok, failed = self._redis.hmget(self._results_key, f"ok:{owner_id}", f"fail:{owner_id}")
        return {"succeeded": int(ok or 0), "failed": int(failed or 0)}

    def _counts_from_values(self, vals: Sequence[Any]) -> Dict[str, int]:
        todo = int(vals[0] or 0)
        doing = int(vals[1] or 0)
        succeeded = int(vals[2] or 0)
        failed = int(vals[3] or 0)
        done_total = succeeded + failed
        total = todo + doing + done_total
        if self._retain_seed and len(vals) > 4:
            total = max(total, int(vals[4] or 0))
        return {
            "total": total,
            "done": done_total,
            "succeeded": succeeded,
            "failed": failed,
            "doing": doing,
            "todo": todo,
        }

    def create_default_dispatch_store(self) -> Optional[Any]:
        return RedisTaskDispatchStore(
            self._task_key,
            redis_client=self._redis,
            task_leased_key=self._leased_key,
            task_meta_key=self._meta_key,
        )

    def close(self) -> None:
        if self._owns_client:
            try:
                self._redis.close()
            except Exception:
                pass
