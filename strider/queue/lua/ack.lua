-- Atomically acknowledge a completed task only if lease_token matches.
-- Cleans processing, lease, payload, meta, per-task progress keys, and records completed tombstone.
-- KEYS: [1] processing, [2] lease, [3] payload, [4] meta, [5] progress_children,
--       [6] progress_sinks, [7] progress_result, [8] completed, [9] ready, [10] delayed, [11] dead, [12] uncertain,
--       [13] tombstone_evictions (optional)
-- ARGV: [1] request_id, [2] lease_token, [3] tombstone_ttl_seconds, [4] max_completed_tombstones, [5] dead_letter_ttl_seconds

if redis.replicate_commands then
    pcall(redis.replicate_commands)
end

local processing_key = KEYS[1]
local lease_key = KEYS[2]
local payload_key = KEYS[3]
local meta_key = KEYS[4]
local progress_children_key = KEYS[5]
local progress_sinks_key = KEYS[6]
local progress_result_key = KEYS[7]
local completed_key = KEYS[8]
local ready_key = KEYS[9]
local delayed_key = KEYS[10]
local dead_key = KEYS[11]
local uncertain_key = KEYS[12]
local evictions_key = KEYS[13]

local request_id = ARGV[1]
local supplied_token = ARGV[2]
local tombstone_ttl = tonumber(ARGV[3]) or 0
local max_tombstones = tonumber(ARGV[4]) or 0
local dead_ttl = tonumber(ARGV[5]) or 0

local lease_raw = redis.call("HGET", lease_key, request_id)
if not lease_raw then
    return 0
end

local lease_obj = cjson.decode(lease_raw)
if lease_obj.lease_token ~= supplied_token then
    return 0
end

local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

local meta_raw = redis.call('HGET', meta_key, request_id)
local epoch = meta_raw and tonumber(cjson.decode(meta_raw).publish_epoch) or 0
if epoch and epoch > 0 then
    redis.call('HSET', KEYS[14], request_id, tostring(epoch))
end

redis.call("ZREM", processing_key, request_id)
redis.call("HDEL", lease_key, request_id)
redis.call("HDEL", payload_key, request_id)
redis.call("HDEL", meta_key, request_id)
if progress_children_key and progress_children_key ~= "" then
    redis.call("DEL", progress_children_key)
end
if progress_sinks_key and progress_sinks_key ~= "" then
    redis.call("DEL", progress_sinks_key)
end
if progress_result_key and progress_result_key ~= "" then
    redis.call("DEL", progress_result_key)
end

if completed_key and completed_key ~= "" and tombstone_ttl > 0 then
    redis.call("ZADD", completed_key, now, request_id)
    redis.call("ZREMRANGEBYSCORE", completed_key, "-inf", now - tombstone_ttl)
    if max_tombstones > 0 then
        local total = tonumber(redis.call("ZCARD", completed_key))
        if total > max_tombstones then
            local evicted = tonumber(redis.call("ZREMRANGEBYRANK", completed_key, 0, total - max_tombstones - 1)) or 0
            if evicted > 0 and evictions_key and evictions_key ~= "" then
                redis.call("INCRBY", evictions_key, evicted)
            end
        end
    end
    redis.call("PEXPIRE", completed_key, math.max(1, math.ceil(tombstone_ttl * 1000)))
end

if dead_ttl > 0 and ready_key and delayed_key and dead_key then
    local active = tonumber(redis.call("ZCARD", ready_key))
        + tonumber(redis.call("ZCARD", delayed_key))
        + tonumber(redis.call("ZCARD", processing_key))
    local uncertain = (uncertain_key and uncertain_key ~= "")
        and tonumber(redis.call("ZCARD", uncertain_key)) or 0
    if active == 0 and uncertain == 0 and tonumber(redis.call("ZCARD", dead_key)) > 0 then
        local ttl_ms = math.max(1, math.ceil(dead_ttl * 1000))
        redis.call("PEXPIRE", dead_key, ttl_ms)
        redis.call("PEXPIRE", payload_key, ttl_ms)
        redis.call("PEXPIRE", meta_key, ttl_ms)
    end
end

return 1
