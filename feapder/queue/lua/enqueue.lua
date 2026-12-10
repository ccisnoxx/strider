-- Atomically enqueue a task into payload/meta and either ready or delayed ZSET.
-- Uses Redis server TIME and enforces optional max_queue_size backlog cap atomically.
-- Returns: 1 = inserted, 0 = duplicate request_id, -1 = queue full (max_queue_size reached)
-- KEYS: [1] ready, [2] delayed, [3] payload, [4] meta, [5] processing (optional)
-- ARGV: [1] request_id, [2] payload_json, [3] priority, [4] delay_seconds, [5] max_retries, [6] max_queue_size

if redis.replicate_commands then
    pcall(redis.replicate_commands)
end

local ready_key = KEYS[1]
local delayed_key = KEYS[2]
local payload_key = KEYS[3]
local meta_key = KEYS[4]
local processing_key = KEYS[5]

local request_id = ARGV[1]
local payload_json = ARGV[2]
local priority = tonumber(ARGV[3]) or 300
local delay_seconds = tonumber(ARGV[4]) or 0
local max_retries = tonumber(ARGV[5]) or 3
local max_queue_size = tonumber(ARGV[6]) or 0

-- Reject duplicate active/dead request_id so payloads are never silently overwritten
if redis.call("HEXISTS", payload_key, request_id) == 1 then
    return 0
end

if max_queue_size > 0 then
    local active = tonumber(redis.call("ZCARD", ready_key))
        + tonumber(redis.call("ZCARD", delayed_key))
    if processing_key and processing_key ~= "" then
        active = active + tonumber(redis.call("ZCARD", processing_key))
    end
    if active >= max_queue_size then
        return -1
    end
end

local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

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
