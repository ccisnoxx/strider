# -*- coding: utf-8 -*-
"""Redis Cluster-safe Queue V2 implementation powered by atomic Lua scripts."""

from collections import deque
import json
from pathlib import Path
import threading
from typing import Any, Callable, Deque, Dict, List, Optional, Tuple
import uuid

import redis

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
    QueueState,
    QueueStats,
    UncertaintyRecord,
)

_LUA_DIR = Path(__file__).resolve().parent / "lua"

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

# Strictly declared-KEYS progress cleanup after purge_expired (Redis Cluster migration safe).
# KEYS: [1] payload_key, [2] dead_key, then 3 keys per req_id (children, sinks, result)
# ARGV: req_id_1, req_id_2, ...
_PURGE_DEAD_PROGRESS_LUA = """
local payload_key = KEYS[1]
local dead_key = KEYS[2]
local cleaned = 0
for i = 1, #ARGV do
    local req_id = ARGV[i]
    if redis.call("HEXISTS", payload_key, req_id) == 0 and (not redis.call("ZSCORE", dead_key, req_id)) then
        local base = 2 + (i - 1) * 3
        redis.call("DEL", KEYS[base + 1], KEYS[base + 2], KEYS[base + 3])
        cleaned = cleaned + 1
    end
end
return cleaned
"""

_RELEASE_DELIVERY_RECEIPT_LUA = """
local raw = redis.call('HGET', KEYS[1], ARGV[1])
if not raw then return 0 end
local rec = cjson.decode(raw)
if rec.state ~= ARGV[2] or tonumber(rec.publish_epoch) ~= tonumber(ARGV[3])
    or rec.lease_token ~= ARGV[4] or tonumber(rec.failed_at) ~= tonumber(ARGV[5]) then
    return 0
end
if ARGV[6] == 'coordinator' then rec.coordinator_pending = false
else rec.tree_pending = false end
if rec.tree_pending or rec.coordinator_pending then
    redis.call('HSET', KEYS[1], ARGV[1], cjson.encode(rec))
else
    redis.call('HDEL', KEYS[1], ARGV[1])
end
return 1
"""

_RELEASE_ACK_LUA = """
if redis.call('HGET', KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end
return redis.call('HDEL', KEYS[1], ARGV[1])
"""


def _load_lua(name: str) -> str:
    return (_LUA_DIR / name).read_text(encoding="utf-8")


def _to_str(val: Any) -> str:
    if isinstance(val, (bytes, bytearray)):
        return val.decode("utf-8")
    return str(val)


_REPLAY_SOURCE_EPOCH_LUA = """
local id = ARGV[1]
if redis.call('HEXISTS', KEYS[1], id) == 1 then return nil end
if not redis.call('ZSCORE', KEYS[2], id) and not redis.call('ZSCORE', KEYS[3], id) then return nil end
local raw = redis.call('HGET', KEYS[4], id)
return raw and tonumber(cjson.decode(raw).publish_epoch) or 0
"""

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
local epoch = tonumber(meta.publish_epoch) or 0
if not meta.failure_run_id or epoch > 0 then
    redis.call('HSET', KEYS[8], req_id, cjson.encode({
        state = 'uncertain', publish_epoch = epoch,
        lease_token = lease_token, failed_at = rec.created_at, tree_pending = not meta.failure_run_id,
        coordinator_pending = epoch > 0
    }))
end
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
    local expected = tonumber(ARGV[11])
    if expected and epoch ~= expected then return 0 end
    if epoch and epoch > 0 then redis.call('HSET', KEYS[17], req_id, tostring(epoch)) end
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
        redis.call('ZADD', completed_key, now, req_id)
        redis.call('ZREMRANGEBYSCORE', completed_key, '-inf', now - comp_ttl)
        if max_tombstones > 0 then
            local count = redis.call('ZCARD', completed_key)
            if count > max_tombstones then
                local evicted = tonumber(redis.call('ZREMRANGEBYRANK', completed_key, 0, count - max_tombstones - 1)) or 0
                if evicted > 0 and evictions_key and evictions_key ~= '' then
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

if ARGV[10] == '1' then
    local staged_key = KEYS[14]
    local epoch = tonumber(ARGV[9]) or 0
    local old = redis.call('HGET', staged_key, req_id)
    if old and (tonumber(cjson.decode(old).publish_epoch) or 0) >= epoch then return 0 end
    local mraw = redis.call('HGET', meta_key, req_id)
    local meta = mraw and cjson.decode(mraw) or {}
    redis.call('HSET', staged_key, req_id, cjson.encode({
        payload = redis.call('HGET', payload_key, req_id), priority = meta.priority or 300,
        max_retries = meta.max_retries or 3, attempts = meta.attempts or 0,
        last_error = meta.last_error, available_at = now + delay, staged_at = now,
        publish_epoch = epoch, replay = true, replay_source = 'uncertain',
        failed_at = redis.call('ZSCORE', uncertain_key, req_id), reset_attempts = reset_attempts == '1'
    }))
    if KEYS[15] and KEYS[15] ~= '' then redis.call('ZADD', KEYS[15], now, req_id) end
    return 1
end
redis.call('HDEL', KEYS[16], req_id)
redis.call('ZREM', uncertain_key, req_id)
redis.call('HDEL', uncertain_meta_key, req_id)
redis.call('PERSIST', payload_key)
redis.call('PERSIST', meta_key)
redis.call('PERSIST', dead_key)
local mraw = redis.call('HGET', meta_key, req_id)
local meta = mraw and cjson.decode(mraw) or {priority = 300, attempts = 0, max_retries = 3}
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
#       [7] dead, [8] staged, [9] lease, [10] parent_children, [11] staged_ts,
#       [12..14] progress children/sinks/result, [15..16] uncertain/uncertain_meta,
#       [17] delivery_receipts, [18] acknowledged_epochs, [19] run_dead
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
                    redis.call("SADD", parent_children_key, request_id)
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
        redis.call("SADD", parent_children_key, request_id)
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
redis.call('HDEL', KEYS[17], request_id)
redis.call('HDEL', KEYS[18], request_id)
if is_replay then
    redis.call("ZREM", replay_key, request_id)
    if uncertain_replay then redis.call('HDEL', KEYS[16], request_id) end
    local run_id = staged.failure_run_id
    if run_id and redis.call("HINCRBY", KEYS[19], run_id, -1) == 0 then
        redis.call("HDEL", KEYS[19], run_id)
    end
    if staged.reset_attempts and not uncertain_replay then
        for i = 12, 14 do
            if KEYS[i] and KEYS[i] ~= "" then redis.call("DEL", KEYS[i]) end
        end
    elseif staged.progress then
        -- Restore the accepted snapshot and restart the normal progress TTL.
        -- Old staged records have no snapshot; leave their live keys untouched.
        local function restore_set(key, entries)
            for offset = 1, #entries, 500 do
                redis.call("SADD", key, unpack(entries, offset, math.min(offset + 499, #entries)))
            end
        end
        restore_set(KEYS[12], staged.progress.children)
        restore_set(KEYS[13], staged.progress.sinks)
        if staged.progress.result then redis.call("SET", KEYS[14], staged.progress.result) end
        if progress_ttl_ms > 0 then
            for i = 12, 14 do redis.call("PEXPIRE", KEYS[i], progress_ttl_ms) end
        end
    end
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
redis.call("HSET", meta_key, request_id, cjson.encode(meta_obj))
if available_at > now then
    redis.call("ZADD", delayed_key, available_at, request_id)
else
    redis.call("ZADD", ready_key, priority, request_id)
end

if parent_request_id ~= "" then
    redis.call("SADD", parent_children_key, request_id)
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
    redis.call("SADD", parent_children_key, child_request_id)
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
    _supports_run_failures: bool = True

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
        self.key_lease = f"{prefix}:lease"
        self.key_meta = f"{prefix}:meta"
        self.key_dead = f"{prefix}:dead"
        self.key_uncertain = f"{prefix}:uncertain"
        self.key_uncertain_meta = f"{prefix}:uncertain_meta"
        self.key_fence = f"{prefix}:fence"
        self.key_progress = f"{prefix}:progress"
        self.key_completed = f"{prefix}:completed"
        self.key_tombstone_evictions = f"{prefix}:tombstone_evictions"
        self.key_staged = f"{prefix}:staged"
        self.key_staged_ts = f"{prefix}:staged_ts"
        self.key_delivery_receipts = f"{prefix}:delivery_receipts"
        self.key_run_dead = f"{prefix}:run_dead"
        self.key_acknowledged_epochs = f"{prefix}:acknowledged_epochs"
        self._ack_scan_cursor = 0
        self._ack_scan_pending: Deque[Tuple[str, int]] = deque()
        self._ack_scan_lock = threading.Lock()

        self._script_enqueue = self._redis.register_script(_load_lua("enqueue.lua"))
        self._script_enqueue_child = self._redis.register_script(
            _load_lua("enqueue_child.lua")
        )
        self._script_claim = self._redis.register_script(_load_lua("claim.lua"))
        self._script_renew = self._redis.register_script(_load_lua("renew.lua"))
        self._script_ack = self._redis.register_script(_load_lua("ack.lua"))
        self._script_nack = self._redis.register_script(_load_lua("nack.lua"))
        self._script_reap = self._redis.register_script(_load_lua("reap.lua"))
        self._script_stats = self._redis.register_script(_load_lua("stats.lua"))
        self._script_update_progress = self._redis.register_script(
            _load_lua("update_progress.lua")
        )
        self._script_task_result = self._redis.register_script(
            _load_lua("task_result.lua")
        )
        self._script_dead_letter_admin = self._redis.register_script(
            _load_lua("dead_letter_admin.lua")
        )
        self._script_is_completed = self._redis.register_script(_IS_COMPLETED_LUA)
        self._script_replay_source = self._redis.register_script(_REPLAY_SOURCE_EPOCH_LUA)
        self._script_get_request_state = self._redis.register_script(
            _REDIS_GET_REQUEST_STATE_LUA
        )
        self._script_record_uncertainty = self._redis.register_script(
            _REDIS_RECORD_UNCERTAINTY_LUA
        )
        self._script_resolve_uncertainty = self._redis.register_script(
            _REDIS_RESOLVE_UNCERTAINTY_LUA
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
            _REDIS_ACTIVATE_STAGED_LUA
        )
        self._script_abort_staged = self._redis.register_script(
            _REDIS_ABORT_STAGED_LUA
        )
        self._script_purge_expired_staged = self._redis.register_script(
            _REDIS_PURGE_EXPIRED_STAGED_LUA
        )
        self._script_stage_enqueue_child = self._redis.register_script(
            _REDIS_STAGE_ENQUEUE_CHILD_LUA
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

    def replay_source_epoch(self, request_id: str) -> Optional[int]:
        epoch = self._call_redis(
            self._script_replay_source,
            keys=[self.key_staged, self.key_dead, self.key_uncertain, self.key_meta],
            args=[request_id],
        )
        return int(epoch) if epoch is not None else None

    def get_run_dead_count(self, run_id: str) -> int:
        return int(self._call_redis(self._redis.hget, self.key_run_dead, run_id) or 0)

    def get_delivery_receipt(self, request_id: str) -> Optional[QueueDeliveryReceipt]:
        self._validate_identifier(request_id, "request_id")
        raw = self._call_redis(self._redis.hget, self.key_delivery_receipts, request_id)
        if raw is None:
            return None
        data = json.loads(_to_str(raw))
        return QueueDeliveryReceipt(
            QueueState(data["state"]), int(data["publish_epoch"]),
            str(data["lease_token"]), float(data["failed_at"]),
            bool(data["tree_pending"]), bool(data["coordinator_pending"]),
        )

    def release_delivery_receipt(self, request_id: str, receipt: QueueDeliveryReceipt) -> bool:
        return bool(self._call_redis(
            self._script_release_delivery, keys=[self.key_delivery_receipts],
            args=[request_id, receipt.state.value, receipt.publish_epoch,
                  receipt.lease_token, receipt.failed_at, "tree"],
        ))

    def release_coordinator_failure(self, request_id: str, receipt: QueueDeliveryReceipt) -> bool:
        return bool(self._call_redis(
            self._script_release_delivery, keys=[self.key_delivery_receipts],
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
                ],
            )
            code = int(res)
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
            ],
            args=[
                request_id,
                payload_json,
                validated_priority,
                validated_delay,
                validated_retries,
                max_q,
                self._tombstone_ttl_arg(),
            ],
        )
        code = int(res)
        if code == -1:
            raise QueueFullError(
                f"Redis queue {self.queue_id!r} backlog reached max_queue_size={max_q}"
            )
        return code == 1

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
                    self.key_run_dead,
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
        cutoff = self._redis_server_now() - float(max_age_seconds)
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
                ep = 0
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
    ) -> int:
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

    def claim(
        self,
        worker_id: str,
        *,
        lease_seconds: float = 60.0,
        count: int = 1,
        failure_run_id: Optional[str] = None,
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
            ],
            args=[worker_id, validated_lease, validated_count, token_prefix, failure_run_id or ""],
        )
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
                    fencing_token=int(lease_data.get("fencing_token", 0)),
                    failure_run_id=failure_run_id,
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
            ],
            args=[
                request_id,
                lease_token,
                self._tombstone_ttl_arg(),
                int(self.governance.max_completed_tombstones or 0),
                self._dead_letter_ttl_arg(),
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
                self.key_run_dead,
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
                self.key_run_dead,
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
            keys=[self.key_lease, self._key_progress_children(parent_request_id)],
            args=[
                parent_request_id,
                lease_token or "",
                child_request_id,
                max_entries,
                self._progress_ttl_arg(),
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
            keys=[self.key_lease, self._key_progress_sinks(request_id)],
            args=[
                request_id,
                lease_token or "",
                pipeline_id,
                max_entries,
                self._progress_ttl_arg(),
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
            ],
            args=["reset", request_id, lease_token or ""],
        )
        status = _to_str(res[0]) if res else "stale"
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
                self.key_run_dead,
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
        return code == 1

    def delete_dead_letter(self, request_id: str) -> bool:
        return self._remove_dead_letter(request_id, expire_only=False)

    def _expire_dead_letter(self, request_id: str) -> bool:
        return self._remove_dead_letter(request_id, expire_only=True)

    def _remove_dead_letter(self, request_id: str, *, expire_only: bool) -> bool:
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
                  self._dead_letter_ttl_arg()],
        )
        return int(res) == 1

    def _purge_expired_dead_letters_detailed(
        self,
        max_age_seconds: Optional[float] = None,
        *,
        limit: int = 500,
    ) -> List[str]:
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
        purged_ids = self._call_redis(
            self._script_dead_letter_admin,
            keys=[
                self.key_ready,
                self.key_delayed,
                self.key_payload,
                self.key_meta,
                self.key_dead,
                self.key_processing,
            ],
            args=["purge_expired", ttl, validated_limit],
        )
        if not purged_ids:
            return []
        id_strs = [_to_str(rid) for rid in purged_ids]
        # Clean up progress keys via declared-KEYS atomic Lua checking HEXISTS/ZSCORE
        # so re-enqueued request_ids are NEVER clobbered and Redis Cluster migration stays safe.
        chunk_size = 50
        for idx in range(0, len(id_strs), chunk_size):
            batch = id_strs[idx : idx + chunk_size]
            keys = [self.key_payload, self.key_dead]
            for rid in batch:
                keys.extend(
                    (
                        self._key_progress_children(rid),
                        self._key_progress_sinks(rid),
                        self._key_progress_result(rid),
                    )
                )
            self._call_redis(self._script_purge_dead_progress, keys=keys, args=batch)
        return id_strs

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
        expected_publish_epoch: Optional[int] = None,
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
                "" if expected_publish_epoch is None else expected_publish_epoch,
            ],
        )
        code = int(res or 0)
        if code == -1:
            raise QueueFullError(
                f"Redis queue {self.queue_id!r} backlog reached max_queue_size={max_q}"
            )
        return code == 1

    def close(self) -> None:
        if self._owns_client and self._redis is not None:
            try:
                self._redis.close()
            except Exception:
                pass
