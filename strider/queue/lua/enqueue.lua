-- Atomically enqueue a task into payload/meta and either ready or delayed ZSET.
-- Uses Redis server TIME, honors completed tombstones, and enforces max_queue_size atomically.
-- Returns: 1 = inserted, 0 = duplicate active/dead/completed request_id, -1 = queue full
-- KEYS: [1] ready, [2] delayed, [3] payload, [4] meta, [5] processing, [6] completed, [7] dead
-- ARGV: [1] request_id, [2] payload_json, [3] priority, [4] delay_seconds, [5] max_retries, [6] max_queue_size, [7] tombstone_ttl_seconds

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
local staged_key = KEYS[8] or ""
local staged_ts_key = KEYS[9] or ""

local request_id = ARGV[1]
local payload_json = ARGV[2]
local priority = tonumber(ARGV[3]) or 300
local delay_seconds = tonumber(ARGV[4]) or 0
local max_retries = tonumber(ARGV[5]) or 3
local max_queue_size = tonumber(ARGV[6]) or 0
local tombstone_ttl = tonumber(ARGV[7]) or 0

local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

-- Reject duplicate active/dead request_id so payloads are never silently overwritten
if redis.call("HEXISTS", payload_key, request_id) == 1 then
    return 0
end

-- Reject already-completed request_id while its tombstone is active (tombstone_ttl <= 0 disables tombstones)
if tombstone_ttl > 0 and completed_key and completed_key ~= "" then
    local completed_at = redis.call("ZSCORE", completed_key, request_id)
    if completed_at then
        if (now - tonumber(completed_at)) < tombstone_ttl then
            return 0
        else
            redis.call("ZREM", completed_key, request_id)
        end
    end
end

if max_queue_size > 0 then
    local active = tonumber(redis.call("ZCARD", ready_key))
        + tonumber(redis.call("ZCARD", delayed_key))
    if processing_key and processing_key ~= "" then
        active = active + tonumber(redis.call("ZCARD", processing_key))
    end
    if staged_key ~= "" then
        local staged_n = tonumber(redis.call("HLEN", staged_key)) or 0
        if redis.call("HEXISTS", staged_key, request_id) == 1 then
            staged_n = math.max(0, staged_n - 1)
        end
        active = active + staged_n
    end
    if active >= max_queue_size then
        return -1
    end
end

if staged_key ~= "" then
    redis.call("HDEL", staged_key, request_id)
end
if staged_ts_key ~= "" then
    redis.call("ZREM", staged_ts_key, request_id)
end

-- Clear any idle dead-letter TTL on shared storage keys now that active work is enqueued
redis.call('HDEL', KEYS[10], request_id)
redis.call('HDEL', KEYS[11], request_id)
redis.call("PERSIST", payload_key)
redis.call("PERSIST", meta_key)
if dead_key and dead_key ~= "" then
    redis.call("PERSIST", dead_key)
end

local meta_obj = {
    priority = priority,
    attempts = 0,
    max_retries = max_retries,
    last_error = cjson.null
}

redis.call("HSET", payload_key, request_id, payload_json)
redis.call("HSET", meta_key, request_id, cjson.encode(meta_obj))

if delay_seconds > 0 then
    redis.call("ZADD", delayed_key, now + delay_seconds, request_id)
else
    redis.call("ZADD", ready_key, priority, request_id)
end

return 1
