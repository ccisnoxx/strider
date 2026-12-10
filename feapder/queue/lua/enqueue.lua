-- Atomically enqueue a task into payload/meta and either ready or delayed ZSET.
-- KEYS: [1] ready, [2] delayed, [3] payload, [4] meta
-- ARGV: [1] request_id, [2] payload_json, [3] priority, [4] available_at, [5] now, [6] max_retries

local ready_key = KEYS[1]
local delayed_key = KEYS[2]
local payload_key = KEYS[3]
local meta_key = KEYS[4]

local request_id = ARGV[1]
local payload_json = ARGV[2]
local priority = tonumber(ARGV[3]) or 300
local available_at = tonumber(ARGV[4]) or 0
local now = tonumber(ARGV[5]) or 0
local max_retries = tonumber(ARGV[6]) or 3

-- Reject duplicate active request_id so in-flight payloads are never overwritten
if redis.call("HEXISTS", payload_key, request_id) == 1 then
    return 0
end

local meta_obj = {
    priority = priority,
    attempts = 0,
    max_retries = max_retries,
    last_error = cjson.null
}

redis.call("HSET", payload_key, request_id, payload_json)
redis.call("HSET", meta_key, request_id, cjson.encode(meta_obj))

if available_at > now then
    redis.call("ZADD", delayed_key, available_at, request_id)
else
    redis.call("ZADD", ready_key, priority, request_id)
end

return 1
