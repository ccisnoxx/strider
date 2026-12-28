-- Atomically negative-acknowledge a task only if lease_token matches, using Redis server TIME.
-- Transitions LEASED -> DELAYED/READY (returns 1) or DEAD if retries exhausted / force_dead (returns 2).
-- Returns 0 if lease_token is missing or stale.
-- KEYS: [1] ready, [2] delayed, [3] processing, [4] lease, [5] meta, [6] dead, [7] payload, [8] uncertain,
--       [9] delivery receipts, [10] run outcomes
-- ARGV: [1] request_id, [2] lease_token, [3] delay_seconds, [4] error_msg, [5] force_dead, [6] dead_letter_ttl_seconds

if redis.replicate_commands then
    pcall(redis.replicate_commands)
end

local ready_key = KEYS[1]
local delayed_key = KEYS[2]
local processing_key = KEYS[3]
local lease_key = KEYS[4]
local meta_key = KEYS[5]
local dead_key = KEYS[6]
local payload_key = KEYS[7]
local uncertain_key = KEYS[8]

local request_id = ARGV[1]
local supplied_token = ARGV[2]
local delay_seconds = tonumber(ARGV[3]) or 0
local error_msg = ARGV[4] or ""
local force_dead = ARGV[5] == "1"
local dead_ttl = tonumber(ARGV[6]) or 0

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

redis.call("ZREM", processing_key, request_id)
redis.call("HDEL", lease_key, request_id)

local meta_obj = { priority = 300, attempts = 1, max_retries = 3, last_error = error_msg }
local meta_raw = redis.call("HGET", meta_key, request_id)
if meta_raw then
    meta_obj = cjson.decode(meta_raw)
end
meta_obj.last_error = error_msg
local attempts = tonumber(meta_obj.attempts) or 1
local max_retries = tonumber(meta_obj.max_retries) or 3
local priority = tonumber(meta_obj.priority) or 300

redis.call("HSET", meta_key, request_id, cjson.encode(meta_obj))

if force_dead or attempts > max_retries then
    redis.call("ZADD", dead_key, now, request_id)
    redis.call('HSET', KEYS[9], request_id, cjson.encode({
        result_ref = record_outcome(KEYS[10], payload_key, request_id, meta_obj, 'dead', supplied_token),
        state = 'dead', root_identity = meta_obj.root_identity,
        generation = meta_obj.generation, publish_epoch = tonumber(meta_obj.publish_epoch) or 0,
        lease_token = supplied_token, failed_at = now, tree_pending = true,
        coordinator_pending = (tonumber(meta_obj.publish_epoch) or 0) > 0
    }))
    if dead_ttl > 0 then
        local active = tonumber(redis.call("ZCARD", ready_key))
            + tonumber(redis.call("ZCARD", delayed_key))
            + tonumber(redis.call("ZCARD", processing_key))
        local uncertain = (uncertain_key and uncertain_key ~= "")
            and tonumber(redis.call("ZCARD", uncertain_key)) or 0
        if active == 0 and uncertain == 0 then
            local ttl_ms = math.max(1, math.ceil(dead_ttl * 1000))
            redis.call("PEXPIRE", dead_key, ttl_ms)
            if payload_key and payload_key ~= "" then
                redis.call("PEXPIRE", payload_key, ttl_ms)
            end
            redis.call("PEXPIRE", meta_key, ttl_ms)
        end
    end
    return 2
end

if delay_seconds > 0 then
    redis.call("ZADD", delayed_key, now + delay_seconds, request_id)
else
    redis.call("ZADD", ready_key, priority, request_id)
end

return 1
