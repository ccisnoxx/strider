-- Atomically replay, delete, or purge expired dead-lettered tasks using Redis server TIME.
-- KEYS: [1] ready, [2] delayed, [3] payload, [4] meta, [5] dead, [6] progress
-- ARGV:
--   mode="replay":        [1] "replay", [2] request_id, [3] reset_attempts ("1"|"0"), [4] delay_seconds
--   mode="delete":        [1] "delete", [2] request_id
--   mode="purge_expired": [1] "purge_expired", [2] max_age_seconds, [3] limit

if redis.replicate_commands then
    pcall(redis.replicate_commands)
end

local ready_key = KEYS[1]
local delayed_key = KEYS[2]
local payload_key = KEYS[3]
local meta_key = KEYS[4]
local dead_key = KEYS[5]
local progress_key = KEYS[6]

local mode = ARGV[1]

if mode == "purge_expired" then
    local max_age_seconds = tonumber(ARGV[2]) or 0
    local limit = tonumber(ARGV[3]) or 500
    if limit <= 0 then
        return 0
    end
    local t = redis.call("TIME")
    local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
    local cutoff = now - max_age_seconds
    local expired_ids = redis.call("ZRANGEBYSCORE", dead_key, "-inf", cutoff, "LIMIT", 0, limit)
    local purged = 0
    for _, req_id in ipairs(expired_ids) do
        redis.call("ZREM", dead_key, req_id)
        redis.call("HDEL", payload_key, req_id)
        redis.call("HDEL", meta_key, req_id)
        redis.call("HDEL", progress_key, req_id)
        purged = purged + 1
    end
    return purged
end

local request_id = ARGV[2]
local reset_attempts = ARGV[3] == "1"
local delay_seconds = tonumber(ARGV[4]) or 0

if not redis.call("ZSCORE", dead_key, request_id) then
    return 0
end

if mode == "delete" then
    redis.call("ZREM", dead_key, request_id)
    redis.call("HDEL", payload_key, request_id)
    redis.call("HDEL", meta_key, request_id)
    redis.call("HDEL", progress_key, request_id)
    return 1
end

if mode == "replay" then
    if redis.call("HEXISTS", payload_key, request_id) == 0 then
        redis.call("ZREM", dead_key, request_id)
        return 0
    end

    redis.call("ZREM", dead_key, request_id)
    local meta_obj = { priority = 300, attempts = 0, max_retries = 3, last_error = cjson.null }
    local meta_raw = redis.call("HGET", meta_key, request_id)
    if meta_raw then
        meta_obj = cjson.decode(meta_raw)
    end
    if reset_attempts then
        meta_obj.attempts = 0
        meta_obj.last_error = cjson.null
        redis.call("HDEL", progress_key, request_id)
    end
    local priority = tonumber(meta_obj.priority) or 300
    redis.call("HSET", meta_key, request_id, cjson.encode(meta_obj))

    local t = redis.call("TIME")
    local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
    if delay_seconds > 0 then
        redis.call("ZADD", delayed_key, now + delay_seconds, request_id)
    else
        redis.call("ZADD", ready_key, priority, request_id)
    end
    return 1
end

return 0
