# -*- coding: utf-8 -*-
"""Redis Cluster-safe Queue V2 implementation powered by atomic Lua scripts."""

from collections import deque
from hashlib import sha256
import json
from pathlib import Path
import threading
from typing import Any, Callable, Deque, Dict, Iterable, List, Optional, Tuple
import uuid

import redis

from strider.core.exceptions import TaskResultConflictError
from strider.queue.root_ack import RELEASE_ROOT_ACKS_LUA, RootAckChanged, inherited_child_identity

_REDIS_TRANSIENT_ERRORS = tuple(
    exc
    for name in (
        "ConnectionError",
        "TimeoutError",
        "ClusterError",
        "RedisClusterException",
        "TryAgainError",
        "ReadOnlyError",
        "BusyLoadingError",
    )
    for exc in (getattr(redis.exceptions, name, None),)
    if exc is not None
) + (OSError,)

from strider.queue.base import (
    DeadLetterEntry,
    Lease,
    QueueBackend,
    QueueDeliveryReceipt,
    QueueCapabilities,
    QueueConnectionError,
    QueueFullError,
    QueueGovernanceConfig,
    QueueLimitError,
    QueueResetConflictError,
    QueueRunOutcomes,
    QueueState,
    QueueStats,
    TaskRecovery,
    UncertaintyRecord,
)

_LUA_DIR = Path(__file__).resolve().parent / "lua"

_RUN_OUTCOME_LUA = """
-- The field boundary is a byte count, not a delimiter restriction on caller IDs.
-- Only success resolves an uncertain write. Inventory and receipts track physical failures.
local function record_outcome(key, payloads, id, meta, state, token, cooperation, output)
    local raw = redis.call('HGET', payloads, id)
    local ok, body = pcall(cjson.decode, raw or '')
    local run = ok and type(body) == 'table' and body.run_id
    local generation = meta and meta.generation
    if type(run) ~= 'string' or run == '' or not generation or generation == '' then
        if state ~= 'succeeded' or (type(run) == 'string' and run ~= '') then
            redis.call('HSET', key, 'unattributed', '1')
        end
        return ''
    end
    local ref = #run .. ':' .. run .. ':' .. generation .. ':' .. id
    if state == 'dead' then
        local previous = redis.call('HGET', key, ref)
        if previous then
            local valid, result = pcall(cjson.decode, previous)
            if not valid or type(result) ~= 'table' or result.state == 'uncertain' then return ref end
        end
    end
    -- A parked legacy generation can outlive its ledger. Preserve its original
    -- evidence when present, even after the delivery receipt was consumed.
    redis.call(token and 'HSET' or 'HSETNX', key, ref, cjson.encode({state=state, lease_token=token, cooperation=cooperation, output=output}))
    return ref
end
"""

_FREEZE_OUTPUT = """
local rid = ARGV[1]
local raw = redis.call('HGET', KEYS[1], rid)
if not raw then return 0 end
local lease = cjson.decode(raw)
if lease.lease_token ~= ARGV[2] or lease.cooperation then return 0 end
local meta = cjson.decode(redis.call('HGET', KEYS[2], rid))
local body = cjson.decode(redis.call('HGET', KEYS[3], rid))
if body.request_id ~= rid or body.run_id ~= ARGV[3] or not meta.generation
    or meta.generation ~= lease.generation then return -1 end
local output = meta.output or {plan=ARGV[4], generation=meta.generation, request_id=rid, fences={}}
if output.plan ~= ARGV[4] or output.generation ~= meta.generation or output.request_id ~= rid then return -1 end
if output.fences[#output.fences] ~= lease.fencing_token then
    table.insert(output.fences, lease.fencing_token)
end
meta.output = output
redis.call('HSET', KEYS[2], rid, cjson.encode(meta))
return 1
"""

# 进度键独立过期，不能以暂存当时仍存在的键反推从未发生过的交付。
_PROGRESS_META_LUA = """
local function mark_progress(key, id, field, value)
    local raw = redis.call('HGET', key, id)
    if not raw then return end
    local m = cjson.decode(raw)
    if field == 'reset' then
        m.sink_count, m.has_result = 0, 0
    elseif (field == 'child_count' or field == 'sink_count') and m[field] then
        -- 只在 SADD 新增后计数。旧集合过期后追加不能抹掉已提交条目。
        m[field] = m[field] + 1
    else
        m[field] = value
    end
    redis.call('HSET', key, id, cjson.encode(m))
end
local function record_child(meta, parent, children, child)
    if redis.call('SADD', children, child) == 1 then
        mark_progress(meta, parent, 'child_count', redis.call('SCARD', children))
    end
end
"""

_BEGIN_GENERATION_LUA = """
-- Only on a successful new admission. Deleting after publish races the new worker.
local function begin_generation(id, receipts, archive, children, sinks, result, version)
    local previous = redis.call('HGET', receipts, id)
    if previous then
        local ref = cjson.decode(previous)
        local field = cjson.encode({id, ref.lease_token})
        if ref.tree_pending and (ref.root_identity or '') ~= '' then
            redis.call('INCR', version)
            field = string.len(id) .. ':' .. id .. ref.root_identity
        end
        redis.call('HSET', archive, field, previous)
        redis.call('HDEL', receipts, id)
    end
    redis.call('DEL', children, sinks, result)
end
"""

_IS_COMPLETED_LUA = """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local score = redis.call("ZSCORE", KEYS[1], ARGV[1])
if not score then
    return 0
end
local ttl = tonumber(ARGV[2]) or 0
if ttl <= 0 then
    return 0
end
local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
if (now - tonumber(score)) >= ttl then
    redis.call("ZREM", KEYS[1], ARGV[1])
    return 0
end
return 1
"""

# 每项使用三个显式进度键。复查原死亡时间和代次，避免误删重领或重提后的进度。
_PURGE_DEAD_PROGRESS_LUA = """
local out = {}
for i = 1, #ARGV, 3 do
    local id = ARGV[i]
    if redis.call('ZSCORE', KEYS[2], id) == ARGV[i+1]
        and redis.call('HEXISTS', KEYS[4], id) == 0 then
        local raw = redis.call('HGET', KEYS[3], id)
        local meta = raw and cjson.decode(raw) or {}
        if (meta.generation or '') == ARGV[i+2] then
            redis.call('ZREM', KEYS[2], id)
            redis.call('HDEL', KEYS[1], id)
            redis.call('HDEL', KEYS[3], id)
            redis.call('DEL', KEYS[i+4], KEYS[i+5], KEYS[i+6])
            out[#out+1] = {id, meta.publish_epoch or 0}
        end
    end
end
return out
"""

_RELEASE_DELIVERY_RECEIPT_LUA = """
local key, field = KEYS[1], ARGV[1]
local raw = redis.call('HGET', key, field)
if ARGV[6] == 'tree' and ARGV[7] ~= '' and (not raw or cjson.decode(raw).lease_token ~= ARGV[4]) then
    key, field = KEYS[3], string.len(field) .. ':' .. field .. ARGV[7]
    raw = redis.call('HGET', key, field)
end
if not raw then return 0 end
local rec = cjson.decode(raw)
if rec.state ~= ARGV[2] or tonumber(rec.publish_epoch) ~= tonumber(ARGV[3])
    or rec.lease_token ~= ARGV[4] or tonumber(rec.failed_at) ~= tonumber(ARGV[5]) then
    return 0
end
if ARGV[6] == 'coordinator' then rec.coordinator_pending = false
else
    if rec.tree_pending and (rec.root_identity or '') ~= '' then redis.call('INCR', KEYS[2]) end
    rec.tree_pending = false
end
if rec.tree_pending or rec.coordinator_pending then
    redis.call('HSET', key, field, cjson.encode(rec))
else
    redis.call('HDEL', key, field)
end
return 1
"""

_RELEASE_ACK_LUA = """
if redis.call('HGET', KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end
return redis.call('HDEL', KEYS[1], ARGV[1])
"""


def _load_lua(name: str) -> str:
    return (_LUA_DIR / name).read_text(encoding="utf-8")


COOPERATION_GUARD_LUA = _load_lua("cooperation.lua")
COOPERATIVE_ACK_LUA = COOPERATION_GUARD_LUA + _load_lua("cooperative_ack.lua")
READ_COOPERATIVE_ACKS_LUA = COOPERATIVE_ACK_LUA + _load_lua("read_cooperative_acks.lua")
_SEAL_COOPERATIVE_ACKS_LUA = COOPERATIVE_ACK_LUA + _load_lua("seal_cooperative_acks.lua")


def _to_str(val: Any) -> str:
    if isinstance(val, (bytes, bytearray)):
        return val.decode("utf-8")
    return str(val)


_REDIS_GET_REQUEST_STATE_LUA = """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local processing_key = KEYS[1]
local ready_key = KEYS[2]
local delayed_key = KEYS[3]
local dead_key = KEYS[4]
local completed_key = KEYS[5]
local uncertain_key = KEYS[6]
local staged_key = KEYS[7]

local req_id = ARGV[1]
local dead_ttl = tonumber(ARGV[2]) or 0
local comp_ttl = tonumber(ARGV[3]) or 0
local include_staged = ARGV[4] == '1'
local function terminal_state(st)
    if include_staged then
        local raw = redis.call('HGET', staged_key, req_id)
        if raw then
            return st .. '|' .. tostring(cjson.decode(raw).publish_epoch or 0)
        end
    end
    return st
end

if redis.call('ZSCORE', processing_key, req_id) then
    return 'leased'
end
if redis.call('ZSCORE', ready_key, req_id) then
    return 'ready'
end
if redis.call('ZSCORE', delayed_key, req_id) then
    return 'delayed'
end
if redis.call('ZSCORE', uncertain_key, req_id) then
    return terminal_state('uncertain')
end
local dead_score = redis.call('ZSCORE', dead_key, req_id)
if dead_score then
    if dead_ttl > 0 then
        local t = redis.call('TIME')
        local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
        if (now - tonumber(dead_score)) >= dead_ttl then
            local staged = redis.call('HGET', staged_key, req_id)
            if staged then
                if include_staged then return 'staged:' .. tostring(cjson.decode(staged).publish_epoch) end
                return ''
            end
            return 'dead_expired'
        end
    end
    return terminal_state('dead')
end
if comp_ttl > 0 then
    local comp_score = redis.call('ZSCORE', completed_key, req_id)
    if comp_score then
        local t = redis.call('TIME')
        local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
        if (now - tonumber(comp_score)) < comp_ttl then
            return 'succeeded'
        end
        redis.call('ZREM', completed_key, req_id)
    end
end
if include_staged and staged_key and staged_key ~= '' then
    local staged_raw = redis.call('HGET', staged_key, req_id)
    if staged_raw then
        local ok, obj = pcall(cjson.decode, staged_raw)
        if ok and type(obj) == 'table' and obj.publish_epoch ~= nil then
            return 'staged:' .. tostring(obj.publish_epoch)
        end
        return 'staged:0'
    end
end
return ''
"""

_REDIS_RECOVERY_PAGE_LUA = "local function state(ARGV)\n" + _REDIS_GET_REQUEST_STATE_LUA + """
end
local out = {}
for i = 3, #ARGV do
    local rid = ARGV[i]
    local st = state({rid, ARGV[1], ARGV[2], '0'})
    local identity = ''
    if st == 'succeeded' or st == '' then
        local ack = redis.call('HGET', KEYS[8], rid)
        if ack then
            st, identity = 'succeeded', ack
        elseif st == 'succeeded' then
            identity = redis.call('GET', KEYS[i+6]) or ''
        end
    end
    out[#out+1] = {st, identity}
end
return out
"""

_REDIS_RECORD_UNCERTAINTY_LUA = """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local processing_key = KEYS[1]
local lease_key = KEYS[2]
local meta_key = KEYS[3]
local uncertain_key = KEYS[4]
local uncertain_meta_key = KEYS[5]
local payload_key = KEYS[6]
local dead_key = KEYS[7]

local req_id = ARGV[1]
local lease_token = ARGV[2]
local record_json = ARGV[3]
local reason = ARGV[4]

if not redis.call('ZSCORE', processing_key, req_id) then
    return 0
end
local lraw = redis.call('HGET', lease_key, req_id)
if not lraw then
    return 0
end
local lobj = cjson.decode(lraw)
if tostring(lobj.lease_token or '') ~= lease_token then
    return 0
end

local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

redis.call('ZREM', processing_key, req_id)
redis.call('HDEL', lease_key, req_id)
-- Clear any dead-letter TTL on shared payload/meta/dead keys while an uncertain task exists
redis.call('PERSIST', payload_key)
redis.call('PERSIST', meta_key)
redis.call('PERSIST', dead_key)

local mraw = redis.call('HGET', meta_key, req_id)
local meta = mraw and cjson.decode(mraw) or {priority = 300, attempts = 1, max_retries = 3}
meta.last_error = reason
redis.call('HSET', meta_key, req_id, cjson.encode(meta))

local rec = cjson.decode(record_json)
if not rec.created_at or tonumber(rec.created_at) <= 0 then
    rec.created_at = now
end
rec.attempts = tonumber(meta.attempts or 0) or 0
redis.call('ZADD', uncertain_key, tonumber(rec.created_at), req_id)
redis.call('HSET', uncertain_meta_key, req_id, cjson.encode(rec))
local ref = record_outcome(KEYS[9], payload_key, req_id, meta, 'uncertain', lease_token)
redis.call('HSET', KEYS[8], req_id, cjson.encode({
    result_ref = ref, state = 'uncertain', root_identity = meta.root_identity, generation = meta.generation, publish_epoch = tonumber(meta.publish_epoch) or 0,
    lease_token = lease_token, failed_at = rec.created_at, tree_pending = true,
    coordinator_pending = (tonumber(meta.publish_epoch) or 0) > 0
}))
return 1
"""

_REDIS_RESOLVE_UNCERTAINTY_LUA = """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local ready_key = KEYS[1]
local delayed_key = KEYS[2]
local processing_key = KEYS[3]
local payload_key = KEYS[4]
local meta_key = KEYS[5]
local uncertain_key = KEYS[6]
local uncertain_meta_key = KEYS[7]
local completed_key = KEYS[8]
local prog_children_key = KEYS[9]
local prog_sinks_key = KEYS[10]
local prog_result_key = KEYS[11]
local dead_key = KEYS[12]
local evictions_key = KEYS[13]

local action = ARGV[1]
local req_id = ARGV[2]
local reset_attempts = ARGV[3]
local delay = tonumber(ARGV[4]) or 0
local max_q = tonumber(ARGV[5]) or 0
local comp_ttl = tonumber(ARGV[6]) or 0
local max_tombstones = tonumber(ARGV[7]) or 0
local dead_ttl = tonumber(ARGV[8]) or 0

if not redis.call('ZSCORE', uncertain_key, req_id) then
    return 0
end

local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

if action == 'mark_completed' then
    local mraw = redis.call('HGET', meta_key, req_id)
    local epoch = mraw and tonumber(cjson.decode(mraw).publish_epoch) or 0
    if epoch and epoch > 0 then redis.call('HSET', KEYS[17], req_id, tostring(epoch)) end
    record_outcome(KEYS[19], payload_key, req_id, mraw and cjson.decode(mraw), 'succeeded', 'mark_completed')
    -- Administrative completion revokes a replay that has not activated yet.
    redis.call('HDEL', KEYS[14], req_id)
    redis.call('ZREM', KEYS[15], req_id)
    redis.call('HDEL', KEYS[16], req_id)
    redis.call('ZREM', uncertain_key, req_id)
    redis.call('HDEL', uncertain_meta_key, req_id)
    redis.call('HDEL', payload_key, req_id)
    redis.call('HDEL', meta_key, req_id)
    redis.call('DEL', prog_children_key, prog_sinks_key, prog_result_key)
    if comp_ttl > 0 then
        local root = mraw and cjson.decode(mraw).root_identity
        if root and root ~= "" then
            redis.call('SET', KEYS[18], root, 'PX', math.ceil(comp_ttl * 1000))
        else
            redis.call('DEL', KEYS[18])
        end
        redis.call('ZADD', completed_key, now, req_id)
        redis.call('ZREMRANGEBYSCORE', completed_key, '-inf', now - comp_ttl)
        if max_tombstones > 0 then
            local count = redis.call('ZCARD', completed_key)
            if count > max_tombstones then
                local evicted = tonumber(redis.call('ZREMRANGEBYRANK', completed_key, 0, count - max_tombstones - 1)) or 0
                if evicted > 0 and evictions_key and evictions_key ~= '' then
                    if not redis.call('GET', evictions_key) then redis.call('DEL', KEYS[20]) end
                    redis.call('INCRBY', evictions_key, evicted)
                end
            end
        end
        redis.call('PEXPIRE', completed_key, math.max(1, math.ceil(comp_ttl * 1000)))
    end
    if dead_ttl > 0 then
        local active = redis.call('ZCARD', ready_key) + redis.call('ZCARD', delayed_key) + redis.call('ZCARD', processing_key)
        local uncertain_rem = redis.call('ZCARD', uncertain_key)
        if active == 0 and uncertain_rem == 0 and redis.call('ZCARD', dead_key) > 0 then
            local ttl_ms = math.max(1, math.ceil(dead_ttl * 1000))
            redis.call('PEXPIRE', dead_key, ttl_ms)
            redis.call('PEXPIRE', payload_key, ttl_ms)
            redis.call('PEXPIRE', meta_key, ttl_ms)
        end
    end
    return 1
end

if redis.call('HEXISTS', payload_key, req_id) == 0 then
    redis.call('ZREM', uncertain_key, req_id)
    redis.call('HDEL', uncertain_meta_key, req_id)
    redis.call('DEL', prog_children_key, prog_sinks_key, prog_result_key)
    return 0
end

if max_q > 0 then
    local active = redis.call('ZCARD', ready_key) + redis.call('ZCARD', delayed_key) + redis.call('ZCARD', processing_key)
    local staged_key = KEYS[14] or ''
    if staged_key ~= '' then
        active = active + (tonumber(redis.call('HLEN', staged_key)) or 0)
    end
    if active >= max_q then
        return -1
    end
end

local parked_meta = redis.call('HGET', meta_key, req_id)
local meta = parked_meta and cjson.decode(parked_meta) or {}
if not meta.generation or meta.generation == '' or
   redis.call('EXISTS', prog_result_key) ~= meta.has_result or
   redis.call('SCARD', prog_children_key) ~= meta.child_count or
   redis.call('SCARD', prog_sinks_key) ~= meta.sink_count then
    return -5
end
if ARGV[10] == '1' then
    local staged_key = KEYS[14]
    local epoch = tonumber(ARGV[9]) or 0
    local old = redis.call('HGET', staged_key, req_id)
    if old and (tonumber(cjson.decode(old).publish_epoch) or 0) >= epoch then return 0 end
    redis.call('HSET', staged_key, req_id, cjson.encode({
        generation = meta.generation, root_identity = meta.root_identity,
        has_result = meta.has_result, child_count = meta.child_count, sink_count = meta.sink_count,
        payload = redis.call('HGET', payload_key, req_id), priority = meta.priority or 300,
        max_retries = meta.max_retries or 3, attempts = meta.attempts or 0,
        last_error = meta.last_error, available_at = now + delay, staged_at = now,
        publish_epoch = epoch, replay = true, replay_source = 'uncertain',
        failed_at = redis.call('ZSCORE', uncertain_key, req_id), reset_attempts = reset_attempts == '1'
    }))
    if KEYS[15] and KEYS[15] ~= '' then redis.call('ZADD', KEYS[15], now, req_id) end
    return 1
end
record_outcome(KEYS[19], payload_key, req_id, meta, 'uncertain', nil)
redis.call('HDEL', KEYS[16], req_id)
redis.call('ZREM', uncertain_key, req_id)
redis.call('HDEL', uncertain_meta_key, req_id)
redis.call('PERSIST', payload_key)
redis.call('PERSIST', meta_key)
redis.call('PERSIST', dead_key)
if reset_attempts == '1' then
    meta.attempts = 0
    meta.last_error = cjson.null
end
redis.call('HSET', meta_key, req_id, cjson.encode(meta))
if delay > 0 then
    redis.call('ZADD', delayed_key, now + delay, req_id)
else
    redis.call('ZADD', ready_key, tonumber(meta.priority or 300) or 300, req_id)
end
return 1
"""


# Two-phase staged publish Lua scripts (single hash-tag `{queue_id}` slot)
# KEYS: [1] ready, [2] delayed, [3] payload, [4] processing, [5] completed, [6] staged
# ARGV: [1] request_id, [2] payload_json, [3] priority, [4] delay_seconds, [5] max_retries,
#       [6] max_queue_size, [7] tombstone_ttl, [8] publish_epoch
_REDIS_STAGE_ENQUEUE_LUA = """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local ready_key = KEYS[1]
local delayed_key = KEYS[2]
local payload_key = KEYS[3]
local processing_key = KEYS[4]
local completed_key = KEYS[5]
local staged_key = KEYS[6]

local request_id = ARGV[1]
local payload_json = ARGV[2]
local priority = tonumber(ARGV[3]) or 300
local delay_seconds = tonumber(ARGV[4]) or 0
local max_retries = tonumber(ARGV[5]) or 3
local max_queue_size = tonumber(ARGV[6]) or 0
local tombstone_ttl = tonumber(ARGV[7]) or 0
local publish_epoch = tonumber(ARGV[8]) or 0

if ARGV[10] ~= '' then
    if (redis.call('GET', KEYS[9]) or '0') ~= ARGV[10] then return -2 end
    local failure = redis.call('HGET', KEYS[8], request_id)
    if failure and ARGV[9] ~= '' then
        local receipt = cjson.decode(failure)
        if receipt.tree_pending and receipt.root_identity == ARGV[9] then return 0 end
    end
    if ARGV[9] ~= '' and redis.call('HEXISTS', KEYS[10], string.len(request_id) .. ':' .. request_id .. ARGV[9]) == 1 then
        return 0
    end
end
local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

if redis.call("HEXISTS", payload_key, request_id) == 1 then
    return 0
end
if tombstone_ttl > 0 and completed_key and completed_key ~= "" then
    local completed_at = redis.call("ZSCORE", completed_key, request_id)
    if completed_at then
        if (now - tonumber(completed_at)) < tombstone_ttl then
            return 0
        end
        redis.call("ZREM", completed_key, request_id)
    end
end

local existing_raw = redis.call("HGET", staged_key, request_id)
if existing_raw then
    local existing_obj = cjson.decode(existing_raw)
    local existing_ep = tonumber(existing_obj.publish_epoch or 0) or 0
    if existing_ep >= publish_epoch then
        return 0
    end
elseif max_queue_size > 0 then
    local active = tonumber(redis.call("ZCARD", ready_key))
        + tonumber(redis.call("ZCARD", delayed_key))
        + tonumber(redis.call("ZCARD", processing_key))
        + tonumber(redis.call("HLEN", staged_key))
    if active >= max_queue_size then
        return -1
    end
end

local staged_obj = {
    payload = payload_json,
    root_identity = ARGV[9],
    priority = priority,
    delay_seconds = delay_seconds,
    available_at = now + delay_seconds,
    max_retries = max_retries,
    publish_epoch = publish_epoch,
    staged_at = now
}
redis.call("HSET", staged_key, request_id, cjson.encode(staged_obj))
local staged_ts_key = KEYS[7] or ""
if staged_ts_key ~= "" then
    redis.call("ZADD", staged_ts_key, now, request_id)
end
return 1
"""

# KEYS: [1] ready, [2] delayed, [3] payload, [4] meta, [5] processing, [6] completed,
#       [7] dead, [8] staged, [9] lease, [10] parent_children
# ARGV: [1] request_id, [2] publish_epoch, [3] max_queue_size, [4] tombstone_ttl,
#       [5] parent_request_id, [6] parent_lease_token, [7] max_children, [8] progress_ttl
_REDIS_ACTIVATE_STAGED_LUA = """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local ready_key = KEYS[1]
local delayed_key = KEYS[2]
local payload_key = KEYS[3]
local meta_key = KEYS[4]
local processing_key = KEYS[5]
local completed_key = KEYS[6]
local dead_key = KEYS[7]
local staged_key = KEYS[8]
local lease_key = KEYS[9]
local parent_children_key = KEYS[10]
local staged_ts_key = KEYS[11] or ""

local request_id = ARGV[1]
local publish_epoch = tonumber(ARGV[2]) or 0
local max_queue_size = tonumber(ARGV[3]) or 0
local tombstone_ttl = tonumber(ARGV[4]) or 0
local parent_request_id = ARGV[5] or ""
local parent_lease_token = ARGV[6] or ""
local max_children = tonumber(ARGV[7]) or 0
local progress_ttl = tonumber(ARGV[8]) or 0

local function del_staged()
    redis.call("HDEL", staged_key, request_id)
    if staged_ts_key ~= "" then
        redis.call("ZREM", staged_ts_key, request_id)
    end
end

local staged_raw = redis.call("HGET", staged_key, request_id)
if not staged_raw then
    -- Idempotent activation if already activated for this exact publish_epoch
    if publish_epoch > 0 then
        local mraw = redis.call("HGET", meta_key, request_id)
        if mraw then
            local mobj = cjson.decode(mraw)
            if (tonumber(mobj.publish_epoch or 0) or 0) == publish_epoch then
                if parent_request_id ~= "" then
                    if parent_lease_token ~= "" then
                        local lease_raw = redis.call("HGET", lease_key, parent_request_id)
                        if not lease_raw then
                            return 0
                        end
                        local lease_obj = cjson.decode(lease_raw)
                        if tostring(lease_obj.lease_token or "") ~= parent_lease_token then
                            return 0
                        end
                    end
                    record_child(meta_key, parent_request_id, parent_children_key, request_id)
                    if progress_ttl > 0 then
                        redis.call("PEXPIRE", parent_children_key, math.max(1, math.ceil(progress_ttl * 1000)))
                    end
                end
                return 1
            end
        end
    end
    if parent_request_id ~= "" then
        if parent_lease_token ~= "" then
            local lease_raw = redis.call("HGET", lease_key, parent_request_id)
            if not lease_raw then
                return 0
            end
            local lease_obj = cjson.decode(lease_raw)
            if tostring(lease_obj.lease_token or "") ~= parent_lease_token then
                return 0
            end
        end
        if redis.call("SISMEMBER", parent_children_key, request_id) == 1 then
            return 1
        end
    end
    return 0
end
local staged = cjson.decode(staged_raw)
if (tonumber(staged.publish_epoch or 0) or 0) ~= publish_epoch then
    return 0
end
if staged.cancelled then return -3 end

local progress_ttl_ms = 0
if progress_ttl > 0 then
    progress_ttl_ms = math.max(1, math.ceil(progress_ttl * 1000))
end

local eff_parent_id = parent_request_id
if eff_parent_id == "" and staged.parent_request_id and staged.parent_request_id ~= cjson.null then
    eff_parent_id = tostring(staged.parent_request_id)
end
if eff_parent_id ~= "" and parent_request_id ~= eff_parent_id then
    -- Caller did not bind the real per-parent progress key (Redis Cluster single-slot safety);
    -- ask Python caller to resolve parent_request_id from staged and retry atomically.
    return -4
end
local eff_parent_token = parent_lease_token
if eff_parent_token == "" and staged.parent_lease_token and staged.parent_lease_token ~= cjson.null then
    eff_parent_token = tostring(staged.parent_lease_token)
end

if eff_parent_id ~= "" and eff_parent_token ~= "" then
    local lease_raw = redis.call("HGET", lease_key, eff_parent_id)
    if not lease_raw then
        -- Keep staged payload intact until coordinator releases 'P' first.
        return -3
    end
    local lease_obj = cjson.decode(lease_raw)
    if tostring(lease_obj.lease_token or "") ~= eff_parent_token then
        -- Keep staged payload intact until coordinator releases 'P' first.
        return -3
    end
end

if parent_request_id ~= "" then
    if redis.call("SISMEMBER", parent_children_key, request_id) == 1 then
        del_staged()
        if progress_ttl_ms > 0 then
            redis.call("PEXPIRE", parent_children_key, progress_ttl_ms)
        end
        return 2
    end
    if max_children > 0 and tonumber(redis.call("SCARD", parent_children_key)) >= max_children then
        -- Keep staged payload intact until coordinator releases 'P' first.
        return -2
    end
end

local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

local is_replay = staged.replay == true
local uncertain_replay = staged.replay_source == 'uncertain'
local replay_key = uncertain_replay and KEYS[15] or dead_key
local replay_time = is_replay and redis.call('ZSCORE', replay_key, request_id) or nil
local source_expired = not replay_time and redis.call('HEXISTS', payload_key, request_id) == 0
if is_replay and (not staged.generation or staged.generation == ''
        or redis.call('EXISTS', KEYS[14]) ~= staged.has_result
        or redis.call('SCARD', KEYS[12]) ~= staged.child_count
        or redis.call('SCARD', KEYS[13]) ~= staged.sink_count) then
    return -5
end
if is_replay and replay_time ~= staged.failed_at and not source_expired then
    del_staged()
    return 0
end
local already_exists = not is_replay and redis.call("HEXISTS", payload_key, request_id) == 1
if not is_replay and not already_exists and tombstone_ttl > 0 and completed_key and completed_key ~= "" then
    local completed_at = redis.call("ZSCORE", completed_key, request_id)
    if completed_at then
        if (now - tonumber(completed_at)) < tombstone_ttl then
            already_exists = true
        else
            redis.call("ZREM", completed_key, request_id)
        end
    end
end

if already_exists then
    del_staged()
    if parent_request_id ~= "" then
        record_child(meta_key, parent_request_id, parent_children_key, request_id)
        if progress_ttl_ms > 0 then
            redis.call("PEXPIRE", parent_children_key, progress_ttl_ms)
        end
    end
    return 2
end

if max_queue_size > 0 then
    local active = tonumber(redis.call("ZCARD", ready_key))
        + tonumber(redis.call("ZCARD", delayed_key))
        + tonumber(redis.call("ZCARD", processing_key))
    if active >= max_queue_size then
        -- Keep staged payload intact so coordinator 'P' entries are never turned into phantom SUCCEEDED tombstones.
        return -1
    end
end

del_staged()
redis.call('HDEL', KEYS[18], request_id)
if is_replay then
    redis.call('HDEL', KEYS[17], request_id)
    redis.call("ZREM", replay_key, request_id)
    if uncertain_replay then redis.call('HDEL', KEYS[16], request_id) end
else
    begin_generation(request_id, KEYS[17], KEYS[19], KEYS[12], KEYS[13], KEYS[14], KEYS[20])
end
redis.call("PERSIST", payload_key)
redis.call("PERSIST", meta_key)
if dead_key and dead_key ~= "" then
    redis.call("PERSIST", dead_key)
end

local priority = tonumber(staged.priority or 300) or 300
local max_retries = tonumber(staged.max_retries or 3) or 3
local available_at = tonumber(staged.available_at or 0) or 0
local meta_obj = {
    generation = is_replay and (staged.generation or "") or ARGV[9],
    has_result = staged.has_result or 0, child_count = staged.child_count or 0, sink_count = staged.sink_count or 0,
    root_identity = staged.root_identity,
    priority = priority,
    attempts = 0,
    max_retries = max_retries,
    last_error = cjson.null,
    publish_epoch = publish_epoch
}
if is_replay and not staged.reset_attempts then
    meta_obj.attempts = tonumber(staged.attempts) or 0
    meta_obj.last_error = staged.last_error or cjson.null
end
redis.call("HSET", payload_key, request_id, tostring(staged.payload or ""))
if uncertain_replay then
    record_outcome(KEYS[21], payload_key, request_id, meta_obj, 'uncertain', nil)
end
redis.call("HSET", meta_key, request_id, cjson.encode(meta_obj))
if available_at > now then
    redis.call("ZADD", delayed_key, available_at, request_id)
else
    redis.call("ZADD", ready_key, priority, request_id)
end

if parent_request_id ~= "" then
    record_child(meta_key, parent_request_id, parent_children_key, request_id)
    if progress_ttl_ms > 0 then
        redis.call("PEXPIRE", parent_children_key, progress_ttl_ms)
    end
end
return 1
"""

# KEYS: [1] staged, [2] staged_ts
# ARGV: [1] request_id, [2] publish_epoch (0 = unconditional)
_REDIS_ABORT_STAGED_LUA = """
local staged_key = KEYS[1]
local staged_ts_key = KEYS[2] or ""
local request_id = ARGV[1]
local publish_epoch = tonumber(ARGV[2]) or 0
local raw = redis.call("HGET", staged_key, request_id)
if not raw then
    if staged_ts_key ~= "" then
        redis.call("ZREM", staged_ts_key, request_id)
    end
    return 0
end
if publish_epoch > 0 then
    local obj = cjson.decode(raw)
    if (tonumber(obj.publish_epoch or 0) or 0) ~= publish_epoch then
        return 0
    end
end
redis.call("HDEL", staged_key, request_id)
if staged_ts_key ~= "" then
    redis.call("ZREM", staged_ts_key, request_id)
end
return 1
"""

# KEYS: [1] staged, [2] staged_ts
# ARGV: [1] max_age_seconds, [2] limit
_REDIS_PURGE_EXPIRED_STAGED_LUA = """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local staged_key = KEYS[1]
local staged_ts_key = KEYS[2]
local max_age = tonumber(ARGV[1]) or 0
local limit = tonumber(ARGV[2]) or 100
if max_age <= 0 or limit <= 0 then
    return 0
end
local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
local cutoff = now - max_age
local expired = redis.call("ZRANGEBYSCORE", staged_ts_key, "-inf", cutoff, "LIMIT", 0, limit)
local purged = 0
for _, rid in ipairs(expired) do
    redis.call("ZREM", staged_ts_key, rid)
    if redis.call("HDEL", staged_key, rid) == 1 then
        purged = purged + 1
    end
end
return purged
"""


# KEYS: [1] ready, [2] delayed, [3] payload, [4] processing, [5] completed, [6] staged,
#       [7] lease, [8] parent_children
# ARGV: [1] parent_request_id, [2] parent_lease_token, [3] child_request_id,
#       [4] child_payload_json, [5] priority, [6] delay_seconds, [7] max_retries,
#       [8] max_queue_size, [9] max_children, [10] tombstone_ttl, [11] progress_ttl,
#       [12] publish_epoch
_REDIS_STAGE_ENQUEUE_CHILD_LUA = """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local ready_key = KEYS[1]
local delayed_key = KEYS[2]
local payload_key = KEYS[3]
local processing_key = KEYS[4]
local completed_key = KEYS[5]
local staged_key = KEYS[6]
local lease_key = KEYS[7]
local parent_children_key = KEYS[8]

local parent_request_id = ARGV[1]
local supplied_token = ARGV[2] or ""
local child_request_id = ARGV[3]
local child_payload_json = ARGV[4]
local priority = tonumber(ARGV[5]) or 300
local delay_seconds = tonumber(ARGV[6]) or 0
local max_retries = tonumber(ARGV[7]) or 3
local max_queue_size = tonumber(ARGV[8]) or 0
local max_children = tonumber(ARGV[9]) or 0
local tombstone_ttl = tonumber(ARGV[10]) or 0
local progress_ttl = tonumber(ARGV[11]) or 0
local publish_epoch = tonumber(ARGV[12]) or 0

if supplied_token ~= "" then
    local lease_raw = redis.call("HGET", lease_key, parent_request_id)
    if not lease_raw then
        return 0
    end
    local lease_obj = cjson.decode(lease_raw)
    if tostring(lease_obj.lease_token or "") ~= supplied_token then
        return 0
    end
end

local progress_ttl_ms = 0
if progress_ttl > 0 then
    progress_ttl_ms = math.max(1, math.ceil(progress_ttl * 1000))
end

if redis.call("SISMEMBER", parent_children_key, child_request_id) == 1 then
    if progress_ttl_ms > 0 then
        redis.call("PEXPIRE", parent_children_key, progress_ttl_ms)
    end
    return 2
end
if max_children > 0 and tonumber(redis.call("SCARD", parent_children_key)) >= max_children then
    return -2
end

local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

local already_exists = redis.call("HEXISTS", payload_key, child_request_id) == 1
if not already_exists and tombstone_ttl > 0 and completed_key and completed_key ~= "" then
    local completed_at = redis.call("ZSCORE", completed_key, child_request_id)
    if completed_at then
        if (now - tonumber(completed_at)) < tombstone_ttl then
            already_exists = true
        else
            redis.call("ZREM", completed_key, child_request_id)
        end
    end
end
if already_exists then
    record_child(KEYS[10], parent_request_id, parent_children_key, child_request_id)
    if progress_ttl_ms > 0 then
        redis.call("PEXPIRE", parent_children_key, progress_ttl_ms)
    end
    return 2
end

local existing_raw = redis.call("HGET", staged_key, child_request_id)
if existing_raw then
    local existing_obj = cjson.decode(existing_raw)
    local existing_ep = tonumber(existing_obj.publish_epoch or 0) or 0
    if existing_ep >= publish_epoch then
        return 2
    end
elseif max_queue_size > 0 then
    local active = tonumber(redis.call("ZCARD", ready_key))
        + tonumber(redis.call("ZCARD", delayed_key))
        + tonumber(redis.call("ZCARD", processing_key))
        + tonumber(redis.call("HLEN", staged_key))
    if active >= max_queue_size then
        return -1
    end
end

local staged_obj = {
    payload = child_payload_json,
    root_identity = ARGV[13],
    priority = priority,
    delay_seconds = delay_seconds,
    available_at = now + delay_seconds,
    max_retries = max_retries,
    publish_epoch = publish_epoch,
    staged_at = now,
    parent_request_id = parent_request_id,
    parent_lease_token = supplied_token
}
redis.call("HSET", staged_key, child_request_id, cjson.encode(staged_obj))
local staged_ts_key = KEYS[9] or ""
if staged_ts_key ~= "" then
    redis.call("ZADD", staged_ts_key, now, child_request_id)
end
return 1
"""


class RedisLeaseQueue(QueueBackend):
    """
    Queue V2 backed by Redis + atomic Lua scripts.

    All keys share a single hash tag (`sq:{<queue_id>}:*`) so multi-key Lua scripts
    execute atomically in both standalone Redis and Redis Cluster environments.
    """

    _CAPABILITIES = QueueCapabilities(
        durable_progress=True,
        durable_task_result=True,
        atomic_child_enqueue=True,
        fencing=True,
        completed_tombstones=True,
        uncertainty_parking=True,
        request_state_inspection=True,
        dead_letter_replay=True,
        distributed=True,
    )
    _supports_staged_publish: bool = True
    _supports_staged_replay: bool = True

    @property
    def capabilities(self) -> QueueCapabilities:
        return self._CAPABILITIES

    def __init__(
        self,
        queue_id: str,
        *,
        redis_client: Optional[Any] = None,
        url: Optional[str] = None,
        host: str = "127.0.0.1",
        port: int = 6379,
        db: int = 0,
        password: Optional[str] = None,
        socket_timeout: float = 5.0,
        socket_connect_timeout: float = 5.0,
        clock: Optional[Callable[[], float]] = None,
        governance: Optional[QueueGovernanceConfig] = None,
        field_encryptor: Optional[Any] = None,
    ):
        """
        Note: All lease timestamps and delayed schedules are computed strictly using
        Redis server TIME inside Lua scripts (the optional `clock` parameter is
        retained only for signature compatibility and is not used for Redis timing).
        """
        if not queue_id or "{" in queue_id or "}" in queue_id:
            raise ValueError(
                f"Invalid queue_id {queue_id!r}: must be non-empty and must not contain '{{' or '}}'"
            )

        self.queue_id = queue_id
        self.governance = governance or QueueGovernanceConfig()
        self.field_encryptor = field_encryptor
        self._deprecated_clock = clock
        self._owns_client = redis_client is None

        if redis_client is not None:
            self._redis = redis_client
        elif url:
            self._redis = redis.Redis.from_url(
                url,
                decode_responses=True,
                socket_timeout=socket_timeout,
                socket_connect_timeout=socket_connect_timeout,
            )
        else:
            self._redis = redis.Redis(
                host=host,
                port=port,
                db=db,
                password=password,
                decode_responses=True,
                socket_timeout=socket_timeout,
                socket_connect_timeout=socket_connect_timeout,
            )

        # Single hash tag `{queue_id}` keeps all keys on the same Redis Cluster hash slot
        prefix = f"sq:{{{queue_id}}}"
        self._prefix = prefix
        self.key_ready = f"{prefix}:ready"
        self.key_delayed = f"{prefix}:delayed"
        self.key_processing = f"{prefix}:processing"
        self.key_payload = f"{prefix}:payload"
        self.key_seed_proofs = f"{prefix}:seed_proofs"
        self.key_cooperation = f"{prefix}:cooperation"
        self.key_cooperative_acks = f"{prefix}:cooperative_acks"
        self.key_cooperative_ack_header = f"{prefix}:cooperative_ack_header"
        self.output_scope = None
        self.retain_output_proof = True
        self._member_grant: Optional[Callable[[], str]] = None
        self._member_owner: Optional[str] = None
        self.key_lease = f"{prefix}:lease"
        self.key_meta = f"{prefix}:meta"
        self.key_dead = f"{prefix}:dead"
        self.key_uncertain = f"{prefix}:uncertain"
        self.key_uncertain_meta = f"{prefix}:uncertain_meta"
        self.key_fence = f"{prefix}:fence"
        self.key_progress = f"{prefix}:progress"
        self.key_completed = f"{prefix}:completed"
        self.key_tombstone_evictions = f"{prefix}:tombstone_evictions"
        self.key_eviction_baseline = f"{prefix}:eviction_baseline"
        self.key_staged = f"{prefix}:staged"
        self.key_staged_ts = f"{prefix}:staged_ts"
        self.key_delivery_receipts = f"{prefix}:delivery_receipts"
        self.key_run_results = f"{prefix}:run_results"
        self.key_acknowledged_epochs = f"{prefix}:acknowledged_epochs"
        self.key_pending_root_acks = f"{prefix}:pending_root_acks"
        self.key_ack_version = f"{prefix}:ack_version"
        self.key_prior_failures = f"{prefix}:prior_failures"
        self._ack_scan_cursor = 0
        self._ack_scan_pending: Deque[Tuple[str, int]] = deque()
        self._ack_scan_lock = threading.Lock()

        self._script_enqueue = self._redis.register_script(
            _BEGIN_GENERATION_LUA + COOPERATION_GUARD_LUA + _load_lua("enqueue.lua")
        )
        self._script_enqueue_child = self._redis.register_script(
            _PROGRESS_META_LUA + _BEGIN_GENERATION_LUA + _load_lua("enqueue_child.lua")
        )
        self._script_claim = self._redis.register_script(COOPERATIVE_ACK_LUA + _load_lua("claim.lua"))
        self._script_renew = self._redis.register_script(_load_lua("renew.lua"))
        self._script_ack = self._redis.register_script(
            _RUN_OUTCOME_LUA + COOPERATIVE_ACK_LUA + _load_lua("ack.lua")
        )
        self._script_nack = self._redis.register_script(_RUN_OUTCOME_LUA + _load_lua("nack.lua"))
        self._script_reap = self._redis.register_script(_RUN_OUTCOME_LUA + _load_lua("reap.lua"))
        self._script_stats = self._redis.register_script(_load_lua("stats.lua"))
        self._script_update_progress = self._redis.register_script(
            _PROGRESS_META_LUA + _load_lua("update_progress.lua")
        )
        self._script_task_result = self._redis.register_script(
            _PROGRESS_META_LUA + _load_lua("task_result.lua")
        )
        self._script_dead_letter_admin = self._redis.register_script(
            _load_lua("dead_letter_admin.lua")
        )
        self._script_is_completed = self._redis.register_script(_IS_COMPLETED_LUA)
        self._script_get_request_state = self._redis.register_script(
            _REDIS_GET_REQUEST_STATE_LUA
        )
        self._script_release_root_ack = self._redis.register_script(RELEASE_ROOT_ACKS_LUA)
        self._script_recovery_page = self._redis.register_script(_REDIS_RECOVERY_PAGE_LUA)
        self._script_inspect_root = self._redis.register_script(
            "local function state()\n" + _REDIS_GET_REQUEST_STATE_LUA + """
end
local ack = redis.call('HGET', KEYS[10], ARGV[1])
if ack then return {'succeeded', ack} end
local st = state()
if st == 'succeeded' then return {st, redis.call('GET', KEYS[9]) or ''} end
local raw = redis.call('HGET', KEYS[8], ARGV[1])
return {st, raw and cjson.decode(raw).root_identity or ''}
"""
        )
        self._script_record_uncertainty = self._redis.register_script(
            _RUN_OUTCOME_LUA + _REDIS_RECORD_UNCERTAINTY_LUA
        )
        self._script_resolve_uncertainty = self._redis.register_script(
            _RUN_OUTCOME_LUA + _REDIS_RESOLVE_UNCERTAINTY_LUA
        )
        self._script_purge_dead_progress = self._redis.register_script(
            _PURGE_DEAD_PROGRESS_LUA
        )
        self._script_release_delivery = self._redis.register_script(_RELEASE_DELIVERY_RECEIPT_LUA)
        self._script_release_ack = self._redis.register_script(_RELEASE_ACK_LUA)
        self._script_stage_enqueue = self._redis.register_script(
            _REDIS_STAGE_ENQUEUE_LUA
        )
        self._script_activate_staged = self._redis.register_script(
            _RUN_OUTCOME_LUA + _PROGRESS_META_LUA + _BEGIN_GENERATION_LUA + _REDIS_ACTIVATE_STAGED_LUA
        )
        self._script_abort_staged = self._redis.register_script(
            _REDIS_ABORT_STAGED_LUA
        )
        self._script_purge_expired_staged = self._redis.register_script(
            _REDIS_PURGE_EXPIRED_STAGED_LUA
        )
        self._script_stage_enqueue_child = self._redis.register_script(
            _PROGRESS_META_LUA + _REDIS_STAGE_ENQUEUE_CHILD_LUA
        )

    def get_shared_redis_client(self) -> Optional[Any]:
        return self._redis

    def _key_progress_children(self, request_id: str) -> str:
        return f"{self._prefix}:progress:children:{request_id}"

    def _key_progress_sinks(self, request_id: str) -> str:
        return f"{self._prefix}:progress:sinks:{request_id}"

    def _key_progress_result(self, request_id: str) -> str:
        return f"{self._prefix}:progress:result:{request_id}"

    def _tombstone_ttl_arg(self) -> float:
        ttl = self.governance.completed_tombstone_ttl_seconds
        return float(ttl) if (ttl is not None and ttl > 0) else 0.0

    def _dead_letter_ttl_arg(self) -> float:
        ttl = self.governance.dead_letter_ttl_seconds
        return float(ttl) if (ttl is not None and ttl > 0) else 0.0

    def _progress_ttl_arg(self) -> float:
        ttl = self.governance.progress_ttl_seconds
        return float(ttl) if (ttl is not None and ttl > 0) else 0.0

    def _call_redis(self, fn, *args, **kwargs):
        try:
            return fn(*args, **kwargs)
        except _REDIS_TRANSIENT_ERRORS as exc:
            raise QueueConnectionError(
                f"Redis Queue V2 error on {self.queue_id!r}: {exc}"
            ) from exc

    def _server_time(self) -> float:
        raw_t = self._call_redis(self._redis.time)
        if isinstance(raw_t, dict):
            raw_t = next(iter(raw_t.values()))
        sec, usec = raw_t
        return float(sec) + float(usec) / 1_000_000.0

    def verify_lease(self, request_id: str, lease_token: str) -> bool:
        if not lease_token:
            return False
        self._validate_identifier(request_id, "request_id")

        def _check():
            pipe = self._redis.pipeline(transaction=False)
            pipe.zscore(self.key_processing, request_id)
            pipe.hget(self.key_lease, request_id)
            return pipe.execute()

        proc_score, lease_raw = self._call_redis(_check)
        if proc_score is None or not lease_raw:
            return False
        try:
            lease_data = json.loads(_to_str(lease_raw))
        except (ValueError, TypeError):
            return False
        return isinstance(lease_data, dict) and lease_data.get("lease_token") == lease_token

    def is_active_or_dead(self, request_id: str) -> bool:
        self._validate_identifier(request_id, "request_id")

        def _check():
            pipe = self._redis.pipeline(transaction=False)
            pipe.zscore(self.key_ready, request_id)
            pipe.zscore(self.key_delayed, request_id)
            pipe.zscore(self.key_processing, request_id)
            pipe.zscore(self.key_dead, request_id)
            pipe.zscore(self.key_uncertain, request_id)
            return pipe.execute()

        scores = self._call_redis(_check)
        return any(score is not None for score in (scores or ()))

    def has_dead_letter(self, request_id: str) -> bool:
        self._validate_identifier(request_id, "request_id")
        score = self._call_redis(self._redis.zscore, self.key_dead, request_id)
        if score is None:
            return False
        ttl = self._dead_letter_ttl_arg()
        if ttl > 0 and (self._server_time() - float(score)) >= ttl:
            self._expire_dead_letter(request_id)
            return False
        return True

    def is_completed(self, request_id: str) -> bool:
        self._validate_identifier(request_id, "request_id")
        ttl = self._tombstone_ttl_arg()
        if ttl <= 0:
            return False
        res = self._call_redis(
            self._script_is_completed,
            keys=[self.key_completed],
            args=[request_id, ttl],
        )
        return int(res) == 1

    def get_request_state(self, request_id: str) -> Optional[QueueState]:
        st, _ = self._inspect_state_lua(request_id, include_staged=False)
        return st

    def inspect_shard_state(
        self, request_id: str
    ) -> Tuple[Optional[QueueState], Optional[int]]:
        return self._inspect_state_lua(request_id, include_staged=True)

    def get_run_outcomes(self, run_id: str) -> QueueRunOutcomes:
        prefix = f"{len(run_id.encode('utf-8'))}:{run_id}:"
        outcomes = QueueRunOutcomes()
        # HSCAN may repeat fields. Retain the generation in the key until all
        # shards and local notifications have been reconciled.
        def pages(key: str):
            cursor = 0
            while True:
                cursor, entries = self._call_redis(self._redis.hscan, key, cursor=cursor, count=500)
                yield from entries.items()
                if not cursor:
                    break

        for field, raw in pages(self.key_run_results):
            ref = _to_str(field)
            if ref == "unattributed":
                outcomes.incomplete = True
            elif ref.startswith(prefix):
                generation, rid = ref[len(prefix):].split(":", 1)
                state = QueueState(json.loads(_to_str(raw))["state"])
                if not generation or not rid or state not in (
                    QueueState.DEAD, QueueState.UNCERTAIN, QueueState.SUCCEEDED
                ):
                    raise ValueError("Invalid queue run outcome")
                outcomes.states[(rid, generation)] = state

        # Pre-upgrade failure receipts can survive both the payload and a new
        # admission. Never attribute them to an arbitrary run by request ID.
        for key in (self.key_delivery_receipts, self.key_prior_failures):
            for _, raw in pages(key):
                ref = json.loads(_to_str(raw)).get("result_ref")
                if not ref:
                    outcomes.incomplete = True
                elif ref.startswith(prefix):
                    generation, rid = ref[len(prefix):].split(":", 1)
                    if (rid, generation) not in outcomes.states:
                        outcomes.incomplete = True
        # An old tree can have consumed its receipt while the body is still
        # present. Verify that every live failure has a matching outcome.
        for inventory, expected in ((self.key_dead, QueueState.DEAD),
                                    (self.key_uncertain, QueueState.UNCERTAIN)):
            cursor = 0
            while True:
                cursor, rows = self._call_redis(self._redis.zscan, inventory, cursor=cursor, count=100)
                ids = [rid for rid, _ in rows]
                if ids:
                    metas = self._call_redis(self._redis.hmget, self.key_meta, ids)
                    for raw_id, meta in zip(ids, metas):
                        rid = _to_str(raw_id)
                        generation = json.loads(_to_str(meta)).get("generation", "") if meta else ""
                        # 同代回放耗尽时，物理 DEAD 与未解决的写入义务并存。
                        actual = outcomes.states.get((rid, generation))
                        if expected == QueueState.DEAD and actual == QueueState.UNCERTAIN:
                            outcomes.uncertain_dead.add((rid, generation))
                            continue
                        if actual == expected:
                            continue
                        payload = self._call_redis(self._redis.hget, self.key_payload, rid)
                        data = json.loads(_to_str(payload)) if payload else {}
                        if not data.get("run_id") or data.get("run_id") == run_id:
                            outcomes.incomplete = True
                if not cursor:
                    break
        return outcomes

    def get_delivery_receipt(self, request_id: str) -> Optional[QueueDeliveryReceipt]:
        self._validate_identifier(request_id, "request_id")
        return self._read_failure(self.key_delivery_receipts, request_id)

    def get_archived_failure(self, request_id: str, identity: str) -> Optional[QueueDeliveryReceipt]:
        # 与 Lua 的 string.len 一致，前缀长度按 UTF-8 字节数计算。
        field = f"{len(request_id.encode('utf-8'))}:{request_id}{identity}"
        return self._read_failure(self.key_prior_failures, field)

    def _read_failure(self, key: str, field: str) -> Optional[QueueDeliveryReceipt]:
        raw = self._call_redis(self._redis.hget, key, field)
        if raw is None:
            return None
        data = json.loads(_to_str(raw))
        return QueueDeliveryReceipt(
            QueueState(data["state"]), int(data["publish_epoch"]),
            str(data["lease_token"]), float(data["failed_at"]),
            bool(data["tree_pending"]), bool(data["coordinator_pending"]),
            str(data.get("generation") or ""),
            str(data.get("root_identity") or ""),
        )

    def release_delivery_receipt(self, request_id: str, receipt: QueueDeliveryReceipt) -> bool:
        return bool(self._call_redis(
            self._script_release_delivery, keys=[self.key_delivery_receipts, self.key_ack_version, self.key_prior_failures],
            args=[request_id, receipt.state.value, receipt.publish_epoch,
                  receipt.lease_token, receipt.failed_at, "tree", receipt.root_identity],
        ))

    def release_coordinator_failure(self, request_id: str, receipt: QueueDeliveryReceipt) -> bool:
        return bool(self._call_redis(
            self._script_release_delivery, keys=[self.key_delivery_receipts, self.key_ack_version],
            args=[request_id, receipt.state.value, receipt.publish_epoch,
                  receipt.lease_token, receipt.failed_at, "coordinator"],
        ))

    def get_acknowledged_epoch(self, request_id: str) -> Optional[int]:
        raw = self._call_redis(self._redis.hget, self.key_acknowledged_epochs, request_id)
        return int(raw) if raw is not None else None

    def sample_acknowledged_epochs(self, *, limit: int = 64) -> List[Tuple[str, int]]:
        with self._ack_scan_lock:
            return self._sample_acknowledged_epochs(limit=limit)

    def _sample_acknowledged_epochs(self, *, limit: int) -> List[Tuple[str, int]]:
        cap = max(0, int(limit))
        if cap == 0:
            return []
        if not self._ack_scan_pending:
            cursor, scanned = self._call_redis(
                self._redis.hscan, self.key_acknowledged_epochs,
                self._ack_scan_cursor, count=cap,
            )
            self._ack_scan_cursor = int(cursor or 0)
            # A compact hash may return every entry even for COUNT 1.
            self._ack_scan_pending.extend(
                (_to_str(rid), int(epoch)) for rid, epoch in (scanned or {}).items()
            )
        records: List[Tuple[str, int]] = []
        while self._ack_scan_pending and len(records) < cap:
            records.append(self._ack_scan_pending.popleft())
        return records

    def release_acknowledged_epoch(self, request_id: str, publish_epoch: int) -> bool:
        return bool(self._call_redis(
            self._script_release_ack, keys=[self.key_acknowledged_epochs],
            args=[request_id, publish_epoch],
        ))

    def _completed_root_key(self, request_id: str) -> str:
        return f"{self._prefix}:completed_root:{request_id}"

    def iter_pending_root_ack_ids(self) -> Iterable[str]:
        cursor = 0
        while True:
            cursor, page = self._call_redis(
                self._redis.hscan, self.key_pending_root_acks, cursor=cursor, count=128
            )
            yield from map(_to_str, page)
            if not cursor:
                return

    def root_ack_version(self, request_id: str = "", priority: int = 300) -> int:
        return int(self._call_redis(self._redis.get, self.key_ack_version) or 0)

    def release_root_acks(self, identities: Dict[str, str]) -> None:
        if identities:
            self._call_redis(self._script_release_root_ack, keys=[self.key_pending_root_acks, self.key_ack_version],
                             args=[value for pair in identities.items() for value in pair])

    def release_root_ack(self, request_id: str, identity: str) -> None:
        self._call_redis(self._script_release_root_ack, keys=[self.key_pending_root_acks, self.key_ack_version],
                         args=[request_id, identity])

    def inspect_recovery_page(self, request_ids: List[str]) -> Dict[str, Tuple[Optional[QueueState], str]]:
        """同一槽内复用单查的优先级和 TTL，未核销的根回执只补足缺失的状态。"""
        for rid in request_ids:
            self._validate_identifier(rid, "request_id")
        rows = self._call_redis(
            self._script_recovery_page,
            keys=[self.key_processing, self.key_ready, self.key_delayed, self.key_dead,
                  self.key_completed, self.key_uncertain, self.key_staged,
                  self.key_pending_root_acks, *(self._completed_root_key(rid) for rid in request_ids)],
            args=[self._dead_letter_ttl_arg(), self._tombstone_ttl_arg(), *request_ids],
        )
        if len(rows) != len(request_ids):
            raise QueueConnectionError("Incomplete recovery state page")
        result = {}
        for rid, (state, identity) in zip(request_ids, rows):
            raw = _to_str(state)
            if raw == "dead_expired":
                self._expire_dead_letter(rid)
                raw = ""
            result[rid] = (QueueState(raw) if raw else None, _to_str(identity))
        return result

    def inspect_task_root(self, request_id: str) -> Tuple[Optional[QueueState], str]:
        self._validate_identifier(request_id, "request_id")
        state, identity = self._call_redis(
            self._script_inspect_root,
            keys=[self.key_processing, self.key_ready, self.key_delayed, self.key_dead,
                  self.key_completed, self.key_uncertain, self.key_staged, self.key_meta,
                  self._completed_root_key(request_id), self.key_pending_root_acks],
            args=[request_id, self._dead_letter_ttl_arg(), self._tombstone_ttl_arg(), "0"],
        )
        raw = _to_str(state)
        return (QueueState(raw) if raw and raw != "dead_expired" else None, _to_str(identity))

    def _inspect_state_lua(
        self, request_id: str, *, include_staged: bool
    ) -> Tuple[Optional[QueueState], Optional[int]]:
        self._validate_identifier(request_id, "request_id")
        res = self._call_redis(
            self._script_get_request_state,
            keys=[
                self.key_processing,
                self.key_ready,
                self.key_delayed,
                self.key_dead,
                self.key_completed,
                self.key_uncertain,
                self.key_staged,
            ],
            args=[
                request_id,
                self._dead_letter_ttl_arg(),
                self._tombstone_ttl_arg(),
                "1" if include_staged else "0",
            ],
        )
        state_str = _to_str(res) if res else ""
        if state_str == "dead_expired":
            self._expire_dead_letter(request_id)
            if include_staged:
                return self._inspect_state_lua(request_id, include_staged=True)
            return None, None
        if not state_str:
            return None, None
        if state_str.startswith("staged:"):
            try:
                return None, int(state_str.split(":", 1)[1])
            except (ValueError, TypeError):
                return None, 0
        if "|" in state_str:
            terminal, staged_epoch = state_str.split("|", 1)
            return QueueState(terminal), int(staged_epoch)
        return QueueState(state_str), None

    def enqueue(
        self,
        request_id: str,
        payload_json: str,
        *,
        priority: int = 300,
        delay_seconds: float = 0.0,
        max_retries: int = 3,
        _publish_epoch: Optional[int] = None,
        _staged: bool = False,
        _root_identity: str = "",
        _ack_version: Optional[int] = None,
        _seed_proof: Optional[Tuple[int, str, float, int, str]] = None,
        _seed_owner_key: Optional[str] = None,
        _barrier: Optional[Tuple[str, Tuple[str, ...]]] = None,
    ) -> bool:
        self._validate_identifier(request_id, "request_id")
        self._validate_payload_size(payload_json)
        validated_priority = self._validate_priority(priority)
        validated_delay = self._validate_delay_seconds(delay_seconds)
        validated_retries = self._validate_max_retries(max_retries)
        max_q = int(self.governance.max_queue_size or 0)
        if _staged:
            res = self._call_redis(
                self._script_stage_enqueue,
                keys=[
                    self.key_ready,
                    self.key_delayed,
                    self.key_payload,
                    self.key_processing,
                    self.key_completed,
                    self.key_staged,
                    self.key_staged_ts,
                    self.key_delivery_receipts,
                    self.key_ack_version,
                    self.key_prior_failures,
                ],
                args=[
                    request_id,
                    payload_json,
                    validated_priority,
                    validated_delay,
                    validated_retries,
                    max_q,
                    self._tombstone_ttl_arg(),
                    int(_publish_epoch or 0),
                    _root_identity,
                    "" if _ack_version is None else _ack_version,
                ],
            )
            code = int(res)
            if code == -2:
                raise RootAckChanged
            if code == -1:
                raise QueueFullError(
                    f"Redis queue {self.queue_id!r} backlog reached max_queue_size={max_q}"
                )
            return code == 1
        res = self._call_redis(
            self._script_enqueue,
            keys=[
                self.key_ready,
                self.key_delayed,
                self.key_payload,
                self.key_meta,
                self.key_processing,
                self.key_completed,
                self.key_dead,
                self.key_staged,
                self.key_staged_ts,
                self.key_delivery_receipts,
                self.key_acknowledged_epochs,
                self.key_prior_failures,
                self._key_progress_children(request_id),
                self._key_progress_sinks(request_id),
                self._key_progress_result(request_id),
                self.key_pending_root_acks,
                self.key_ack_version,
                *([self.key_seed_proofs] if _seed_proof else []),
                *([_seed_owner_key or self.key_seed_proofs] if _seed_owner_key or _barrier else []),
                *(_barrier[1] if _barrier else ()),
            ],
            args=[
                request_id,
                payload_json,
                validated_priority,
                validated_delay,
                validated_retries,
                max_q,
                self._tombstone_ttl_arg(),
                uuid.uuid4().hex,
                _root_identity,
                "" if _ack_version is None else _ack_version,
                *(_seed_proof or ()),
                *([_barrier[0]] if _barrier else []),
            ],
        )
        code = int(res)
        if code == -3:
            raise ValueError("投种授权已失效")
        if code == -2:
            raise RootAckChanged
        if code == -1:
            raise QueueFullError(
                f"Redis queue {self.queue_id!r} backlog reached max_queue_size={max_q}"
            )
        return code == 1

    def recovery_time(self) -> float:
        return self._server_time()

    def bind_recovery_seeds(self, generation: str, dataset: Optional[str]) -> Tuple[str, int]:
        """队列独立分配数据集标识，控制端首次绑定后不允许同名空库重新初始化。"""
        result = self._call_redis(
            self._redis.eval,
            """
            if ARGV[2] == '' and redis.call('EXISTS', KEYS[1]) == 0 then
                redis.call('HSET', KEYS[1], 'generation', ARGV[1], 'dataset', ARGV[3], 'count', 0)
            end
            local dataset = redis.call('HGET', KEYS[1], 'dataset')
            if not dataset or (ARGV[2] ~= '' and dataset ~= ARGV[2])
                or redis.call('HGET', KEYS[1], 'generation') ~= ARGV[1] then return nil end
            local n = tonumber(redis.call('HGET', KEYS[1], 'count'))
            if not n or redis.call('HLEN', KEYS[1]) ~= 3 + n * 2 then return nil end
            return {dataset, n}
            """,
            1, self.key_seed_proofs, generation, dataset or "", uuid.uuid4().hex,
        )
        if not result:
            raise ValueError("恢复种子队列代次或索引不完整")
        return _to_str(result[0]), result[1]

    def verify_recovery_seed(
        self, position: int, dataset: str, expected: Optional[Tuple[str, str]] = None,
    ) -> str:
        """单槽原子读取位置、反向索引和活跃正文或已完成墓碑，ACK 并发时不拼接两次观察。"""
        result = self._call_redis(
            self._redis.eval,
            """
            if redis.call('HGET', KEYS[1], 'dataset') ~= ARGV[2] then return nil end
            local raw = redis.call('HGET', KEYS[1], ARGV[1])
            if not raw then return nil end
            local id = cjson.decode(raw)[1]
            if redis.call('HGET', KEYS[1], 'id:' .. id) ~= ARGV[1] then return nil end
            local payload = redis.call('HGET', KEYS[2], id)
            local completed = redis.call('ZSCORE', KEYS[3], id)
            local active = 0
            for k = 4, 8 do
                if redis.call('ZSCORE', KEYS[k], id) then active = active + 1 end
            end
            local meta = redis.call('HGET', KEYS[9], id)
            if payload and meta and not completed and active == 1 then
                if redis.call('ZSCORE', KEYS[6], id) and redis.call('HEXISTS', KEYS[10], id) == 0 then
                    return nil
                end
                return {raw, payload}
            end
            if completed and not payload and not meta and active == 0 then return {raw} end
            return nil
            """,
            10, self.key_seed_proofs, self.key_payload, self.key_completed, self.key_ready,
            self.key_delayed, self.key_processing, self.key_dead, self.key_uncertain,
            self.key_meta, self.key_lease, position, dataset,
        )
        if not result:
            raise ValueError("恢复种子缺少位置、请求正文或完成证据")
        request_id, identity, digest = json.loads(result[0])
        if expected is not None and expected != (request_id, identity):
            raise ValueError("恢复种子顺序、请求 ID 或正文冲突")
        if len(result) == 2 and sha256(_to_str(result[1]).encode()).hexdigest() != digest:
            raise ValueError("恢复种子实际请求正文已变化")
        return identity

    def enqueue_recovery_seed(
        self, position: int, request_id: str, payload: str, *, identity: str,
        priority: int, max_retries: int, deadline: float, owner_epoch: int,
        owner_key: Optional[str], dataset: str,
        barrier: Optional[Tuple[str, Tuple[str, ...]]] = None,
    ) -> bool:
        proof = json.dumps([request_id, identity, sha256(payload.encode()).hexdigest()])
        inserted = self.enqueue(
            request_id, payload, priority=priority, max_retries=max_retries,
            _seed_proof=(position, proof, deadline, owner_epoch, dataset), _seed_owner_key=owner_key,
            _barrier=barrier,
        )
        if not inserted:
            self.verify_recovery_seed(position, dataset, (request_id, identity))
        return inserted

    def _peek_staged_parent_id(
        self, request_id: str, *, publish_epoch: int
    ) -> Optional[str]:
        raw = self._call_redis(self._redis.hget, self.key_staged, request_id)
        if not raw:
            return None
        try:
            obj = json.loads(_to_str(raw))
        except (ValueError, TypeError):
            return None
        if not isinstance(obj, dict):
            return None
        if int(obj.get("publish_epoch") or 0) != int(publish_epoch):
            return None
        pid = obj.get("parent_request_id")
        return str(pid) if pid else None

    def activate_staged_publish(
        self,
        request_id: str,
        *,
        publish_epoch: int,
        parent_request_id: Optional[str] = None,
        parent_lease_token: Optional[str] = None,
    ) -> int:
        self._validate_identifier(request_id, "request_id")
        eff_parent_id = parent_request_id
        if eff_parent_id is not None:
            self._validate_identifier(eff_parent_id, "parent_request_id")
        else:
            eff_parent_id = self._peek_staged_parent_id(
                request_id, publish_epoch=int(publish_epoch)
            )
            if eff_parent_id is not None:
                self._validate_identifier(eff_parent_id, "parent_request_id")
        max_q = int(self.governance.max_queue_size or 0)
        max_children = int(self.governance.max_children_per_task or 0)
        code = 0
        for _ in range(2):
            parent_children_key = (
                self._key_progress_children(eff_parent_id)
                if eff_parent_id is not None
                else self.key_progress
            )
            res = self._call_redis(
                self._script_activate_staged,
                keys=[
                    self.key_ready,
                    self.key_delayed,
                    self.key_payload,
                    self.key_meta,
                    self.key_processing,
                    self.key_completed,
                    self.key_dead,
                    self.key_staged,
                    self.key_lease,
                    parent_children_key,
                    self.key_staged_ts,
                    self._key_progress_children(request_id),
                    self._key_progress_sinks(request_id),
                    self._key_progress_result(request_id),
                    self.key_uncertain,
                    self.key_uncertain_meta,
                    self.key_delivery_receipts,
                    self.key_acknowledged_epochs,
                    self.key_prior_failures,
                    self.key_ack_version,
                    self.key_run_results,
                ],
                args=[
                    request_id,
                    int(publish_epoch),
                    max_q,
                    self._tombstone_ttl_arg(),
                    eff_parent_id or "",
                    parent_lease_token or "",
                    max_children,
                    self._progress_ttl_arg(),
                    uuid.uuid4().hex,
                ],
            )
            code = int(res or 0)
            if code == -4:
                resolved = self._peek_staged_parent_id(
                    request_id, publish_epoch=int(publish_epoch)
                )
                if resolved and resolved != eff_parent_id:
                    self._validate_identifier(resolved, "parent_request_id")
                    eff_parent_id = resolved
                    continue
                return 0
            break
        if code == -1:
            raise QueueFullError(
                f"Redis queue {self.queue_id!r} backlog reached max_queue_size={max_q}"
            )
        if code == -2:
            raise QueueLimitError(
                f"Parent task {eff_parent_id!r} exceeded max_children_per_task={max_children}"
            )
        if code == -5:
            raise QueueConnectionError(f"Missing staged replay progress for {request_id!r}, epoch={publish_epoch}")
        return code

    def abort_staged_publish(self, request_id: str, *, publish_epoch: int) -> bool:
        self._validate_identifier(request_id, "request_id")
        res = self._call_redis(
            self._script_abort_staged,
            keys=[self.key_staged, self.key_staged_ts],
            args=[request_id, int(publish_epoch or 0)],
        )
        return int(res or 0) == 1

    def _redis_server_now(self) -> float:
        raw_t = self._call_redis(self._redis.time)
        if isinstance(raw_t, dict):
            raw_t = next(iter(raw_t.values()))
        sec, usec = raw_t
        return float(sec) + float(usec) / 1_000_000.0

    def list_expired_staged_publishes(
        self, *, max_age_seconds: float, limit: int = 100
    ) -> List[Tuple[str, int]]:
        if max_age_seconds <= 0 or limit <= 0:
            return []
        return self._staged_before(self._redis_server_now() - float(max_age_seconds), limit)

    def cancelled_replays(self, limit: int) -> List[Tuple[str, int]]:
        return self._staged_before(-1, limit)

    def _staged_before(self, cutoff: float, limit: int) -> List[Tuple[str, int]]:
        raw_ids = self._call_redis(
            self._redis.zrangebyscore,
            self.key_staged_ts,
            "-inf",
            cutoff,
            start=0,
            num=int(limit),
        )
        if not raw_ids:
            return []
        rids = [_to_str(rid) for rid in raw_ids]
        raw_vals = self._call_redis(self._redis.hmget, self.key_staged, rids)
        out: List[Tuple[str, int]] = []
        orphan_ts_ids: List[str] = []
        for rid, raw in zip(rids, raw_vals or []):
            if not raw:
                orphan_ts_ids.append(rid)
                continue
            try:
                obj = json.loads(_to_str(raw))
                ep = int(obj.get("publish_epoch") or 0) if isinstance(obj, dict) else 0
            except (ValueError, TypeError):
                obj = None
                ep = 0
            if cutoff != -1 or (isinstance(obj, dict) and obj.get("cancelled")):
                out.append((rid, ep))
        if orphan_ts_ids:
            self._call_redis(self._redis.zrem, self.key_staged_ts, *orphan_ts_ids)
        return out

    def touch_staged_publish(self, request_id: str, *, publish_epoch: int) -> bool:
        self._validate_identifier(request_id, "request_id")
        if self.get_staged_publish_epoch(request_id) != int(publish_epoch):
            return False
        now = self._redis_server_now()
        self._call_redis(self._redis.zadd, self.key_staged_ts, {request_id: now}, xx=True)
        return True

    def get_staged_publish_epoch(self, request_id: str) -> Optional[int]:
        self._validate_identifier(request_id, "request_id")
        raw = self._call_redis(self._redis.hget, self.key_staged, request_id)
        if not raw:
            return None
        try:
            obj = json.loads(_to_str(raw))
            if isinstance(obj, dict) and obj.get("publish_epoch") is not None:
                return int(obj["publish_epoch"])
        except (ValueError, TypeError):
            return None
        return None

    def enqueue_child_with_progress(
        self,
        parent_request_id: str,
        child_request_id: str,
        child_payload_json: str,
        *,
        lease_token: Optional[str] = None,
        priority: int = 300,
        delay_seconds: float = 0.0,
        max_retries: int = 3,
        _publish_epoch: Optional[int] = None,
        _staged: bool = False,
        _root_identity: str = "",
    ) -> int:
        if not _root_identity:
            _root_identity = inherited_child_identity(
                self, parent_request_id, child_request_id, child_payload_json, lease_token
            )
        self._validate_identifier(parent_request_id, "parent_request_id")
        self._validate_identifier(child_request_id, "child_request_id")
        self._validate_payload_size(child_payload_json)
        validated_priority = self._validate_priority(priority)
        validated_delay = self._validate_delay_seconds(delay_seconds)
        validated_retries = self._validate_max_retries(max_retries)
        max_q = int(self.governance.max_queue_size or 0)
        max_children = int(self.governance.max_children_per_task or 0)
        if _staged:
            res = self._call_redis(
                self._script_stage_enqueue_child,
                keys=[
                    self.key_ready,
                    self.key_delayed,
                    self.key_payload,
                    self.key_processing,
                    self.key_completed,
                    self.key_staged,
                    self.key_lease,
                    self._key_progress_children(parent_request_id),
                    self.key_staged_ts,
                    self.key_meta,
                ],
                args=[
                    parent_request_id,
                    lease_token or "",
                    child_request_id,
                    child_payload_json,
                    validated_priority,
                    validated_delay,
                    validated_retries,
                    max_q,
                    max_children,
                    self._tombstone_ttl_arg(),
                    self._progress_ttl_arg(),
                    int(_publish_epoch or 0),
                    _root_identity,
                ],
            )
            code = int(res)
            if code == -1:
                raise QueueFullError(
                    f"Redis queue {self.queue_id!r} backlog reached max_queue_size={max_q}"
                )
            if code == -2:
                raise QueueLimitError(
                    f"Parent task {parent_request_id!r} exceeded max_children_per_task={max_children}"
                )
            return code
        res = self._call_redis(
            self._script_enqueue_child,
            keys=[
                self.key_ready,
                self.key_delayed,
                self.key_payload,
                self.key_meta,
                self.key_processing,
                self.key_completed,
                self.key_dead,
                self.key_lease,
                self._key_progress_children(parent_request_id),
                self.key_staged,
                self.key_staged_ts,
                self.key_delivery_receipts,
                self.key_acknowledged_epochs,
                self.key_prior_failures,
                self._key_progress_children(child_request_id),
                self._key_progress_sinks(child_request_id),
                self._key_progress_result(child_request_id),
                self.key_pending_root_acks,
                self.key_ack_version,
            ],
            args=[
                parent_request_id,
                lease_token or "",
                child_request_id,
                child_payload_json,
                validated_priority,
                validated_delay,
                validated_retries,
                max_q,
                max_children,
                self._tombstone_ttl_arg(),
                self._progress_ttl_arg(),
                uuid.uuid4().hex,
                _root_identity,
            ],
        )
        code = int(res)
        if code == -1:
            raise QueueFullError(
                f"Redis queue {self.queue_id!r} backlog reached max_queue_size={max_q}"
            )
        if code == -2:
            raise QueueLimitError(
                f"Parent task {parent_request_id!r} exceeded max_children_per_task={max_children}"
            )
        return code

    def _bind_cooperation(self, grant: Callable[[], str], owner_key: Optional[str]) -> None:
        """只由已到齐的 F04 Worker 绑定。控制授权逐操作获取，拒绝复用其他成员的队列。"""
        if self._member_grant is not None and self._member_grant != grant:
            raise ValueError("该队列实例已绑定其他协作成员")
        self._member_grant = grant
        self._member_owner = owner_key

    def _membership_keys(self) -> List[str]:
        keys = [self.key_cooperation, self.key_cooperative_ack_header, self.key_cooperative_acks, self.key_seed_proofs]
        if self._member_owner:
            keys.append(self._member_owner)
        return keys

    def _seal_cooperative_acks(self) -> str:
        if not self._member_grant:
            raise ValueError("缺少协作成员授权")
        keys = self._membership_keys()
        # 第 5 个位置留给同库的控制键。异库的有效期由授权限定。
        if not self._member_owner:
            keys.append(self.key_seed_proofs)
        keys.extend([self.key_run_results, self.key_ready, self.key_delayed, self.key_processing,
                     self.key_staged, self.key_dead, self.key_uncertain, self.key_payload, self.key_lease])
        seal = self._call_redis(
            self._redis.eval, _SEAL_COOPERATIVE_ACKS_LUA,
            len(keys), *keys, self._member_grant(),
        )
        if not seal:
            raise ValueError("协作 ACK 身份、排空状态或证据不完整，拒绝封存")
        return _to_str(seal)

    def claim(
        self,
        worker_id: str,
        *,
        lease_seconds: float = 60.0,
        count: int = 1,
    ) -> List[Lease]:
        self._validate_identifier(worker_id, "worker_id")
        validated_lease = self._validate_lease_seconds(lease_seconds)
        validated_count = self._validate_count(
            count, max_limit=self.governance.max_claim_count, field_name="count"
        )
        if validated_count <= 0:
            return []
        token_prefix = uuid.uuid4().hex
        raw_items = self._call_redis(
            self._script_claim,
            keys=[
                self.key_ready,
                self.key_delayed,
                self.key_processing,
                self.key_payload,
                self.key_lease,
                self.key_meta,
                self.key_fence,
                self.key_tombstone_evictions,
                self.key_eviction_baseline,
                *self._membership_keys(),
            ],
            args=[worker_id, validated_lease, validated_count, token_prefix, int(self._tombstone_ttl_arg() > 0),
                  self._member_grant() if self._member_grant else ""],
        )
        if raw_items == -1:
            raise ValueError("协作队列领取资格失效或 ACK 证据不连续")
        leases: List[Lease] = []
        for entry in raw_items or []:
            req_id = _to_str(entry[0])
            lease_data = json.loads(_to_str(entry[1]))
            payload_json = _to_str(entry[2])
            leases.append(
                Lease(
                    request_id=req_id,
                    worker_id=str(lease_data["worker_id"]),
                    lease_token=str(lease_data["lease_token"]),
                    attempt_id=str(lease_data["attempt_id"]),
                    attempt=int(lease_data["attempt"]),
                    lease_expires_at=float(lease_data["lease_expires_at"]),
                    priority=int(lease_data["priority"]),
                    payload=payload_json,
                    generation=str(lease_data.get("generation") or ""),
                    fencing_token=int(lease_data.get("fencing_token", 0)),
                    result_expected=bool(int(entry[3])),
                )
            )
        return leases

    def renew(
        self,
        request_id: str,
        lease_token: str,
        *,
        lease_seconds: float = 60.0,
    ) -> bool:
        self._validate_identifier(request_id, "request_id")
        validated_lease = self._validate_lease_seconds(lease_seconds)
        res = self._call_redis(
            self._script_renew,
            keys=[self.key_processing, self.key_lease],
            args=[request_id, lease_token, validated_lease],
        )
        return int(res) == 1

    @property
    def tracks_output(self):
        return self.output_scope is not None and self._member_grant is None

    def freeze_output(self, lease, run, kind, digest, counts):
        """副作用前绑定本代义务。复用租约重试不会重复登记 fence。"""
        plan = json.dumps([1, self.output_scope, run, kind, digest, counts],
                          ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        status = self._call_redis(
            self._redis.eval, _FREEZE_OUTPUT, 3, self.key_lease, self.key_meta, self.key_payload,
            lease.request_id, lease.lease_token, run, plan,
        )
        if status == -1:
            raise TaskResultConflictError("重试改变了本代已冻结的输出义务")
        return status == 1

    def ack(self, request_id: str, lease_token: str) -> bool:
        self._validate_identifier(request_id, "request_id")
        res = self._call_redis(
            self._script_ack,
            keys=[
                self.key_processing,
                self.key_lease,
                self.key_payload,
                self.key_meta,
                self._key_progress_children(request_id),
                self._key_progress_sinks(request_id),
                self._key_progress_result(request_id),
                self.key_completed,
                self.key_ready,
                self.key_delayed,
                self.key_dead,
                self.key_uncertain,
                self.key_tombstone_evictions,
                self.key_acknowledged_epochs,
                self._completed_root_key(request_id),
                self.key_pending_root_acks,
                self.key_run_results,
                self.key_eviction_baseline,
                *self._membership_keys(),
            ],
            args=[
                request_id,
                lease_token,
                self._tombstone_ttl_arg(),
                int(self.governance.max_completed_tombstones or 0),
                self._dead_letter_ttl_arg(),
                self._member_grant() if self._member_grant else "",
                int(self.tracks_output),
                int(self.retain_output_proof),
            ],
        )
        return int(res) == 1

    def nack(
        self,
        request_id: str,
        lease_token: str,
        *,
        delay_seconds: float = 0.0,
        error: str = "",
        force_dead: bool = False,
    ) -> int:
        self._validate_identifier(request_id, "request_id")
        validated_delay = self._validate_delay_seconds(delay_seconds)
        safe_error = self._truncate_error(error)
        res = self._call_redis(
            self._script_nack,
            keys=[
                self.key_ready,
                self.key_delayed,
                self.key_processing,
                self.key_lease,
                self.key_meta,
                self.key_dead,
                self.key_payload,
                self.key_uncertain,
                self.key_delivery_receipts,
                self.key_run_results,
            ],
            args=[
                request_id,
                lease_token,
                validated_delay,
                safe_error,
                "1" if force_dead else "0",
                self._dead_letter_ttl_arg(),
            ],
        )
        return int(res)

    def _reap_expired_detailed(
        self,
        *,
        retry_delay_seconds: float = 0.0,
        limit: int = 100,
        _purge_staged: bool = True,
    ) -> Tuple[int, int, List[str]]:
        validated_delay = self._validate_delay_seconds(retry_delay_seconds)
        validated_limit = self._validate_count(
            limit, max_limit=self.governance.max_reap_limit, field_name="limit"
        )
        if validated_limit <= 0:
            return 0, 0, []
        res = self._call_redis(
            self._script_reap,
            keys=[
                self.key_ready,
                self.key_delayed,
                self.key_processing,
                self.key_lease,
                self.key_meta,
                self.key_dead,
                self.key_payload,
                self.key_uncertain,
                self.key_delivery_receipts,
                self.key_run_results,
            ],
            args=[validated_delay, validated_limit, self._dead_letter_ttl_arg()],
        )
        raw_dead_ids = res[2] if (res and len(res) > 2 and res[2]) else []
        dead_ids = [_to_str(rid) for rid in raw_dead_ids]
        staged_ttl = float(
            getattr(self.governance, "staged_publish_ttl_seconds", 0.0) or 0.0
        )
        if _purge_staged and staged_ttl > 0:
            self._call_redis(
                self._script_purge_expired_staged,
                keys=[self.key_staged, self.key_staged_ts],
                args=[staged_ttl, validated_limit],
            )
        return int(res[0]), int(res[1]), dead_ids

    def reap_expired(
        self,
        *,
        retry_delay_seconds: float = 0.0,
        limit: int = 100,
    ) -> Tuple[int, int]:
        requeued, dead, _ = self._reap_expired_detailed(
            retry_delay_seconds=retry_delay_seconds, limit=limit
        )
        return requeued, dead

    def stats(self) -> QueueStats:
        ready, delayed, processing, dead = self._call_redis(
            self._script_stats,
            keys=[self.key_ready, self.key_delayed, self.key_processing, self.key_dead],
            args=[],
        )
        uncertain = self._call_redis(self._redis.zcard, self.key_uncertain) or 0
        raw_evictions = self._call_redis(self._redis.get, self.key_tombstone_evictions)
        evictions = int(_to_str(raw_evictions)) if raw_evictions else 0
        return QueueStats(
            ready=int(ready),
            delayed=int(delayed),
            processing=int(processing),
            dead=int(dead),
            uncertain=int(uncertain),
            completed_tombstone_evictions=evictions,
        )

    def get_dead_letters(self, limit: int = 100) -> List[DeadLetterEntry]:
        validated_limit = self._validate_count(
            limit, max_limit=self.governance.max_reap_limit, field_name="limit"
        )
        if validated_limit <= 0:
            return []
        items = self._call_redis(
            self._redis.zrange, self.key_dead, 0, validated_limit - 1, withscores=True
        )
        entries: List[DeadLetterEntry] = []
        for raw_id, failed_at in items or []:
            req_id = _to_str(raw_id)
            payload_raw = self._call_redis(self._redis.hget, self.key_payload, req_id)
            meta_raw = self._call_redis(self._redis.hget, self.key_meta, req_id)
            meta = json.loads(_to_str(meta_raw)) if meta_raw else {}
            entries.append(
                DeadLetterEntry(
                    request_id=req_id,
                    failed_at=float(failed_at),
                    payload=_to_str(payload_raw) if payload_raw is not None else None,
                    attempts=int(meta.get("attempts", 0)),
                    last_error=meta.get("last_error"),
                )
            )
        return entries

    def set_item_selection_pending(self, lease: Lease, pending: bool, selection_id: str) -> bool:
        rid = lease.request_id
        result = self._call_redis(
            self._script_task_result,
            keys=[self.key_lease, self._key_progress_result(rid), self._key_progress_sinks(rid),
                  self._key_progress_children(rid), self.key_meta],
            args=["selection", rid, lease.lease_token, lease.generation, int(pending), selection_id],
        )
        status = _to_str(result[0])
        if status == "stale":
            return False
        if status != "ok":
            raise TaskResultConflictError(f"Unverified item selection ({status}) for request_id={rid}")
        return True

    def read_task_recovery(
        self, lease: Lease, *, read_result: bool = True,
    ) -> Optional[TaskRecovery]:
        rid = lease.request_id
        result = self._call_redis(
            self._script_task_result,
            keys=[self.key_lease, self._key_progress_result(rid), self._key_progress_sinks(rid),
                  self._key_progress_children(rid), self.key_meta],
            args=["read", rid, lease.lease_token, lease.generation],
        )
        status = _to_str(result[0])
        if status == "stale":
            return None
        if status not in ("ok", "legacy_children") or (status == "legacy_children" and not read_result):
            raise TaskResultConflictError(f"Incomplete task recovery ({status}) for request_id={rid}")
        raw = _to_str(result[1]) if read_result and result[1] is not None else None
        return TaskRecovery(raw, {
            "children": sorted(_to_str(v) for v in result[2]),
            "pipelines": sorted(_to_str(v) for v in result[3]),
        }, legacy_children=status == "legacy_children")

    def get_task_progress(self, request_id: str) -> Dict[str, List[str]]:
        self._validate_identifier(request_id, "request_id")

        def _fetch():
            pipe = self._redis.pipeline(transaction=False)
            pipe.smembers(self._key_progress_children(request_id))
            pipe.smembers(self._key_progress_sinks(request_id))
            return pipe.execute()

        raw_children, raw_sinks = self._call_redis(_fetch)
        return {
            "children": sorted(_to_str(v) for v in (raw_children or ())),
            "pipelines": sorted(_to_str(v) for v in (raw_sinks or ())),
        }

    def has_child_progress(self, parent_request_id: str, child_request_id: str) -> bool:
        self._validate_identifier(parent_request_id, "parent_request_id")
        self._validate_identifier(child_request_id, "child_request_id")
        return bool(
            self._call_redis(
                self._redis.sismember,
                self._key_progress_children(parent_request_id),
                child_request_id,
            )
        )

    def count_child_progress(self, parent_request_id: str) -> int:
        self._validate_identifier(parent_request_id, "parent_request_id")
        return int(
            self._call_redis(
                self._redis.scard,
                self._key_progress_children(parent_request_id),
            )
            or 0
        )

    def check_child_progress(
        self, parent_request_id: str, child_request_id: str
    ) -> Tuple[bool, int]:
        self._validate_identifier(parent_request_id, "parent_request_id")
        self._validate_identifier(child_request_id, "child_request_id")
        key = self._key_progress_children(parent_request_id)

        def _fetch():
            pipe = self._redis.pipeline(transaction=False)
            pipe.sismember(key, child_request_id)
            pipe.scard(key)
            return pipe.execute()

        is_member, count = self._call_redis(_fetch)
        return bool(is_member), int(count or 0)

    def has_task_progress(self, request_id: str) -> bool:
        self._validate_identifier(request_id, "request_id")

        def _fetch():
            pipe = self._redis.pipeline(transaction=False)
            pipe.scard(self._key_progress_children(request_id))
            pipe.scard(self._key_progress_sinks(request_id))
            return pipe.execute()

        child_cnt, sink_cnt = self._call_redis(_fetch)
        return (int(child_cnt or 0) + int(sink_cnt or 0)) > 0

    def record_child_enqueued(
        self,
        parent_request_id: str,
        child_request_id: str,
        *,
        lease_token: Optional[str] = None,
    ) -> bool:
        self._validate_identifier(parent_request_id, "parent_request_id")
        self._validate_identifier(child_request_id, "child_request_id")
        max_entries = int(self.governance.max_children_per_task or 0)
        res = self._call_redis(
            self._script_update_progress,
            keys=[self.key_lease, self._key_progress_children(parent_request_id), self.key_meta],
            args=[
                parent_request_id,
                lease_token or "",
                child_request_id,
                max_entries,
                self._progress_ttl_arg(),
                "child_count",
            ],
        )
        code = int(res)
        if code == -1:
            raise QueueLimitError(
                f"Task progress children for {parent_request_id!r} exceeded limit {max_entries}"
            )
        return code == 1

    def record_pipeline_committed(
        self,
        request_id: str,
        pipeline_id: str,
        *,
        lease_token: Optional[str] = None,
    ) -> bool:
        self._validate_identifier(request_id, "request_id")
        if not isinstance(pipeline_id, str) or not pipeline_id:
            raise QueueLimitError("pipeline_id must be a non-empty string")
        max_entries = int(self.governance.max_pipeline_receipts_per_task or 0)
        res = self._call_redis(
            self._script_update_progress,
            keys=[self.key_lease, self._key_progress_sinks(request_id), self.key_meta],
            args=[
                request_id,
                lease_token or "",
                pipeline_id,
                max_entries,
                self._progress_ttl_arg(),
                "sink_count",
            ],
        )
        code = int(res)
        if code == -1:
            raise QueueLimitError(
                f"Task progress pipelines for {request_id!r} exceeded limit {max_entries}"
            )
        return code == 1

    def get_task_result(self, request_id: str) -> Optional[str]:
        self._validate_identifier(request_id, "request_id")
        raw = self._call_redis(self._redis.get, self._key_progress_result(request_id))
        if raw is None:
            return None
        return _to_str(raw)

    def save_task_result(
        self,
        request_id: str,
        result_json: str,
        *,
        lease_token: Optional[str] = None,
        overwrite: bool = False,
    ) -> Tuple[str, Optional[str]]:
        self._validate_identifier(request_id, "request_id")
        self._validate_progress_bytes(result_json)
        res = self._call_redis(
            self._script_task_result,
            keys=[
                self.key_lease,
                self._key_progress_result(request_id),
                self._key_progress_sinks(request_id),
                self._key_progress_children(request_id),
                self.key_meta,
            ],
            args=[
                "save",
                request_id,
                lease_token or "",
                result_json,
                "1" if overwrite else "0",
                self._progress_ttl_arg(),
            ],
        )
        status = _to_str(res[0]) if res else "stale"
        if status == "conflict":
            raise TaskResultConflictError("Conflicting progress before filtered TaskResult save")
        raw_val = (
            _to_str(res[1])
            if (res and len(res) > 1 and res[1] is not None)
            else ""
        )
        val = raw_val if raw_val != "" else None
        return status, val

    def reset_task_progress(
        self,
        request_id: str,
        *,
        lease_token: Optional[str] = None,
    ) -> bool:
        self._validate_identifier(request_id, "request_id")
        res = self._call_redis(
            self._script_task_result,
            keys=[
                self.key_lease,
                self._key_progress_result(request_id),
                self._key_progress_sinks(request_id),
                self._key_progress_children(request_id),
                self.key_meta,
            ],
            args=["reset", request_id, lease_token or ""],
        )
        status = _to_str(res[0]) if res else "stale"
        if status == "missing_children":
            raise QueueResetConflictError(f"Unverified child progress for request_id={request_id}")
        if status == "has_children":
            child_n = _to_str(res[1]) if (res and len(res) > 1) else "1"
            raise QueueResetConflictError(
                f"Cannot reset task progress for request_id={request_id}: "
                f"{child_n} child request(s) were already enqueued"
            )
        return status == "reset"

    def replay_dead_letter(
        self,
        request_id: str,
        *,
        reset_attempts: bool = True,
        delay_seconds: float = 0.0,
        _publish_epoch: Optional[int] = None,
        _staged: bool = False,
    ) -> bool:
        self._validate_identifier(request_id, "request_id")
        delay = self._validate_delay_seconds(delay_seconds)
        max_q = int(self.governance.max_queue_size or 0)
        res = self._call_redis(
            self._script_dead_letter_admin,
            keys=[
                self.key_ready,
                self.key_delayed,
                self.key_payload,
                self.key_meta,
                self.key_dead,
                self.key_processing,
                self._key_progress_children(request_id),
                self._key_progress_sinks(request_id),
                self._key_progress_result(request_id),
                self.key_staged,
                self.key_staged_ts,
                self.key_delivery_receipts,
            ],
            args=[
                "replay",
                request_id,
                "1" if reset_attempts else "0",
                delay,
                max_q,
                self._dead_letter_ttl_arg(),
                int(_publish_epoch or 0),
                1 if _staged else 0,
            ],
        )
        code = int(res)
        if code == -1:
            raise QueueFullError(
                f"Redis queue {self.queue_id!r} backlog reached max_queue_size={max_q}"
            )
        if code == -5:
            raise QueueConnectionError(f"Missing progress or generation before replay for {request_id!r}")
        return code == 1

    def delete_dead_letter(self, request_id: str, *, _expected_epoch: Optional[int] = None) -> bool:
        return self._remove_dead_letter(request_id, expire_only=False, expected_epoch=_expected_epoch)

    def _expire_dead_letter(self, request_id: str) -> bool:
        return self._remove_dead_letter(request_id, expire_only=True)

    def _remove_dead_letter(
        self, request_id: str, *, expire_only: bool, expected_epoch: Optional[int] = None
    ) -> bool:
        self._validate_identifier(request_id, "request_id")
        res = self._call_redis(
            self._script_dead_letter_admin,
            keys=[
                self.key_ready,
                self.key_delayed,
                self.key_payload,
                self.key_meta,
                self.key_dead,
                self.key_processing,
                self._key_progress_children(request_id),
                self._key_progress_sinks(request_id),
                self._key_progress_result(request_id),
                self.key_staged,
                self.key_staged_ts,
                self.key_delivery_receipts,
            ],
            args=["expire" if expire_only else "delete", request_id, "0", 0.0, 0,
                  self._dead_letter_ttl_arg(), "" if expected_epoch is None else expected_epoch],
        )
        return int(res) == 1

    def _purge_expired_dead_letters_detailed(
        self,
        max_age_seconds: Optional[float] = None,
        *,
        limit: int = 500,
    ) -> List[Tuple[str, int]]:
        validated_limit = self._validate_count(
            limit, max_limit=self.governance.max_reap_limit, field_name="limit"
        )
        if validated_limit <= 0:
            return []
        raw_ttl = (
            max_age_seconds
            if max_age_seconds is not None
            else self.governance.dead_letter_ttl_seconds
        )
        ttl = self._validate_ttl_seconds(raw_ttl, field_name="max_age_seconds")
        if ttl is None:
            return []
        candidates = self._call_redis(
            self._script_dead_letter_admin,
            keys=[
                self.key_ready,
                self.key_delayed,
                self.key_payload,
                self.key_meta,
                self.key_dead,
                self.key_processing,
                self.key_staged,
            ],
            args=["purge_expired", ttl, validated_limit],
        )
        purged: List[Tuple[str, int]] = []
        for idx in range(0, len(candidates), 50):
            keys = [self.key_payload, self.key_dead, self.key_meta, self.key_staged]
            args: List[Any] = []
            for raw_id, score, generation in candidates[idx:idx + 50]:
                rid = _to_str(raw_id)
                args.extend((rid, score, generation))
                keys.extend((self._key_progress_children(rid), self._key_progress_sinks(rid),
                             self._key_progress_result(rid)))
            rows = self._call_redis(self._script_purge_dead_progress, keys=keys, args=args)
            purged.extend((_to_str(rid), int(epoch)) for rid, epoch in rows)
        return purged

    def purge_expired_dead_letters(
        self,
        max_age_seconds: Optional[float] = None,
        *,
        limit: int = 500,
    ) -> int:
        return len(
            self._purge_expired_dead_letters_detailed(
                max_age_seconds=max_age_seconds, limit=limit
            )
        )

    def record_uncertainty(
        self,
        request_id: str,
        lease_token: str,
        record: UncertaintyRecord,
    ) -> bool:
        self._validate_identifier(request_id, "request_id")
        safe_reason = self._truncate_error(record.reason)
        rec_dict = record.to_dict()
        rec_dict["request_id"] = request_id
        rec_dict["reason"] = safe_reason
        res = self._call_redis(
            self._script_record_uncertainty,
            keys=[
                self.key_processing,
                self.key_lease,
                self.key_meta,
                self.key_uncertain,
                self.key_uncertain_meta,
                self.key_payload,
                self.key_dead,
                self.key_delivery_receipts,
                self.key_run_results,
            ],
            args=[
                request_id,
                lease_token,
                json.dumps(rec_dict, ensure_ascii=False, separators=(",", ":")),
                safe_reason,
            ],
        )
        return int(res or 0) == 1

    def get_uncertainties(self, limit: int = 100) -> List[UncertaintyRecord]:
        validated_limit = self._validate_count(
            limit, max_limit=self.governance.max_reap_limit, field_name="limit"
        )
        if validated_limit <= 0:
            return []
        items = self._call_redis(
            self._redis.zrange,
            self.key_uncertain,
            0,
            validated_limit - 1,
            withscores=True,
        )
        records: List[UncertaintyRecord] = []
        for raw_id, created_at in items or []:
            req_id = _to_str(raw_id)
            raw_meta = self._call_redis(
                self._redis.hget, self.key_uncertain_meta, req_id
            )
            payload_raw = self._call_redis(self._redis.hget, self.key_payload, req_id)
            data = json.loads(_to_str(raw_meta)) if raw_meta else {"request_id": req_id}
            if not data.get("created_at"):
                data["created_at"] = float(created_at)
            records.append(
                UncertaintyRecord.from_dict(
                    data,
                    payload=_to_str(payload_raw) if payload_raw is not None else None,
                )
            )
        return records

    def resolve_uncertainty(
        self,
        request_id: str,
        *,
        action: str = "replay",
        reset_attempts: bool = True,
        delay_seconds: float = 0.0,
        _publish_epoch: Optional[int] = None,
        _staged: bool = False,
    ) -> bool:
        self._validate_identifier(request_id, "request_id")
        if action not in ("replay", "mark_completed"):
            raise ValueError(
                f"Invalid resolve_uncertainty action {action!r}; expected 'replay' or 'mark_completed'"
            )
        delay = self._validate_delay_seconds(delay_seconds)
        max_q = int(self.governance.max_queue_size or 0)
        res = self._call_redis(
            self._script_resolve_uncertainty,
            keys=[
                self.key_ready,
                self.key_delayed,
                self.key_processing,
                self.key_payload,
                self.key_meta,
                self.key_uncertain,
                self.key_uncertain_meta,
                self.key_completed,
                self._key_progress_children(request_id),
                self._key_progress_sinks(request_id),
                self._key_progress_result(request_id),
                self.key_dead,
                self.key_tombstone_evictions,
                self.key_staged,
                self.key_staged_ts,
                self.key_delivery_receipts,
                self.key_acknowledged_epochs,
                self._completed_root_key(request_id),
                self.key_run_results,
                self.key_eviction_baseline,
            ],
            args=[
                action,
                request_id,
                "1" if reset_attempts else "0",
                delay,
                max_q,
                self._tombstone_ttl_arg(),
                int(self.governance.max_completed_tombstones or 0),
                self._dead_letter_ttl_arg(),
                int(_publish_epoch or 0),
                1 if _staged else 0,
            ],
        )
        code = int(res or 0)
        if code == -1:
            raise QueueFullError(
                f"Redis queue {self.queue_id!r} backlog reached max_queue_size={max_q}"
            )
        if code == -5:
            raise QueueConnectionError(f"Missing progress or generation before uncertainty replay for {request_id!r}")
        return code == 1

    def close(self) -> None:
        if self._owns_client and self._redis is not None:
            try:
                self._redis.close()
            except Exception:
                pass
