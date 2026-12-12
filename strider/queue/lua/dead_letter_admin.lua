-- Atomically replay, delete, or purge expired dead-lettered tasks using Redis server TIME.
-- Replay enforces max_queue_size and dead_letter_ttl_seconds atomically.
-- KEYS: [1] ready, [2] delayed, [3] payload, [4] meta, [5] dead, [6] processing,
--       [7] progress_children (optional), [8] progress_sinks (optional), [9] progress_result (optional)
--       [10] staged, [11] staged_ts, [12] delivery_receipts, [13] run_dead (replay)
-- ARGV:
--   mode="replay":        [1] "replay", [2] request_id, [3] reset_attempts ("1"|"0"), [4] delay_seconds, [5] max_queue_size, [6] dead_letter_ttl_seconds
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
local processing_key = KEYS[6]
local progress_children_key = KEYS[7]
local progress_sinks_key = KEYS[8]
local progress_result_key = KEYS[9]

local mode = ARGV[1]

local function clear_progress_keys()
    if progress_children_key and progress_children_key ~= "" then
        redis.call("DEL", progress_children_key)
    end
    if progress_sinks_key and progress_sinks_key ~= "" then
        redis.call("DEL", progress_sinks_key)
    end
    if progress_result_key and progress_result_key ~= "" then
        redis.call("DEL", progress_result_key)
    end
end

if mode == "purge_expired" then
    local max_age_seconds = tonumber(ARGV[2]) or 0
    local limit = tonumber(ARGV[3]) or 500
    if limit <= 0 then
        return {}
    end
    local t = redis.call("TIME")
    local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
    local cutoff = now - max_age_seconds
    local expired_ids = redis.call("ZRANGEBYSCORE", dead_key, "-inf", cutoff, "LIMIT", 0, limit)
    for _, req_id in ipairs(expired_ids) do
        redis.call("ZREM", dead_key, req_id)
        redis.call("HDEL", payload_key, req_id)
        redis.call("HDEL", meta_key, req_id)
    end
    return expired_ids
end

local request_id = ARGV[2]
local reset_attempts = ARGV[3] == "1"
local delay_seconds = tonumber(ARGV[4]) or 0
local max_queue_size = tonumber(ARGV[5]) or 0
local dead_ttl = tonumber(ARGV[6]) or 0

local dead_score = redis.call("ZSCORE", dead_key, request_id)
if not dead_score then
    return 0
end

if mode == "delete" or mode == "expire" then
    if mode == 'expire' then
        local t = redis.call('TIME')
        local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
        if dead_ttl <= 0 or now - tonumber(dead_score) < dead_ttl then return 0 end
    else
        -- Explicit deletion cancels an accepted but not yet activated replay.
        redis.call('HDEL', KEYS[10], request_id)
        redis.call('ZREM', KEYS[11], request_id)
    end
    redis.call("ZREM", dead_key, request_id)
    redis.call("HDEL", payload_key, request_id)
    redis.call("HDEL", meta_key, request_id)
    clear_progress_keys()
    return 1
end

if mode == "replay" then
    local t = redis.call("TIME")
    local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

    if dead_ttl > 0 and (now - tonumber(dead_score)) >= dead_ttl then
        redis.call("ZREM", dead_key, request_id)
        redis.call("HDEL", payload_key, request_id)
        redis.call("HDEL", meta_key, request_id)
        clear_progress_keys()
        return 0
    end

    if redis.call("HEXISTS", payload_key, request_id) == 0 then
        redis.call("ZREM", dead_key, request_id)
        clear_progress_keys()
        return 0
    end

    if max_queue_size > 0 then
        local active = tonumber(redis.call("ZCARD", ready_key))
            + tonumber(redis.call("ZCARD", delayed_key))
        if processing_key and processing_key ~= "" then
            active = active + tonumber(redis.call("ZCARD", processing_key))
        end
        local staged_key = KEYS[10] or ""
        if staged_key ~= "" then
            active = active + (tonumber(redis.call("HLEN", staged_key)) or 0)
        end
        if active >= max_queue_size then
            return -1
        end
    end

    if ARGV[8] == "1" then
        local staged_key = KEYS[10]
        local epoch = tonumber(ARGV[7]) or 0
        local old = redis.call("HGET", staged_key, request_id)
        if old and (tonumber(cjson.decode(old).publish_epoch) or 0) >= epoch then return 0 end
        local mraw = redis.call("HGET", meta_key, request_id)
        local meta = mraw and cjson.decode(mraw) or {}
        local staged = {
            payload = redis.call("HGET", payload_key, request_id),
            priority = meta.priority or 300, max_retries = meta.max_retries or 3,
            attempts = meta.attempts or 0, last_error = meta.last_error,
            failure_run_id = meta.failure_run_id,
            available_at = now + delay_seconds, staged_at = now, publish_epoch = epoch,
            replay = true, failed_at = dead_score, reset_attempts = reset_attempts
        }
        if not reset_attempts then
            -- A TTL sweep may delete the original keys before this epoch activates.
            staged.progress = {
                children = redis.call("SMEMBERS", progress_children_key),
                sinks = redis.call("SMEMBERS", progress_sinks_key),
                result = redis.call("GET", progress_result_key)
            }
        end
        redis.call("HSET", staged_key, request_id, cjson.encode(staged))
        if KEYS[11] and KEYS[11] ~= "" then redis.call("ZADD", KEYS[11], now, request_id) end
        return 1
    end

    redis.call("PERSIST", payload_key)
    redis.call("PERSIST", meta_key)
    redis.call("PERSIST", dead_key)

    redis.call("ZREM", dead_key, request_id)
    redis.call('HDEL', KEYS[12], request_id)
    local meta_obj = { priority = 300, attempts = 0, max_retries = 3, last_error = cjson.null }
    local meta_raw = redis.call("HGET", meta_key, request_id)
    if meta_raw then
        meta_obj = cjson.decode(meta_raw)
    end
    local run_id = meta_obj.failure_run_id
    if run_id then
        if redis.call("HINCRBY", KEYS[13], run_id, -1) == 0 then redis.call("HDEL", KEYS[13], run_id) end
        meta_obj.failure_run_id = nil
    end
    if reset_attempts then
        meta_obj.attempts = 0
        meta_obj.last_error = cjson.null
        clear_progress_keys()
    end
    local priority = tonumber(meta_obj.priority) or 300
    redis.call("HSET", meta_key, request_id, cjson.encode(meta_obj))

    if delay_seconds > 0 then
        redis.call("ZADD", delayed_key, now + delay_seconds, request_id)
    else
        redis.call("ZADD", ready_key, priority, request_id)
    end
    return 1
end

return 0
