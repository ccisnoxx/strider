-- Atomically replay, delete, or purge expired dead-lettered tasks using Redis server TIME.
-- Replay enforces max_queue_size and dead_letter_ttl_seconds atomically.
-- KEYS: [1] ready, [2] delayed, [3] payload, [4] meta, [5] dead, [6] processing,
--       [7] progress_children (optional), [8] progress_sinks (optional), [9] progress_result (optional)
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
    -- 先选候选，声明各请求的进度键后在同一槽内复验并删除。
    local out = {}
    -- 已被回放占用的前缀不能饿死后续过期记录。
    local offset = 0
    repeat
        local ids = redis.call("ZRANGEBYSCORE", dead_key, "-inf", cutoff, "LIMIT", offset, limit, "WITHSCORES")
        for i = 1, #ids, 2 do
            local id = ids[i]
            if redis.call('HEXISTS', KEYS[7], id) == 0 then
                local raw = redis.call("HGET", meta_key, id)
                local meta = raw and cjson.decode(raw) or {}
                out[#out+1] = {id, ids[i+1], meta.generation or ''}
                if #out == limit then return out end
            end
        end
        offset = offset + limit
    until #ids < limit * 2
    return out
end

local request_id = ARGV[2]
local reset_attempts = ARGV[3] == "1"
local delay_seconds = tonumber(ARGV[4]) or 0
local max_queue_size = tonumber(ARGV[5]) or 0
local dead_ttl = tonumber(ARGV[6]) or 0

local dead_score = redis.call("ZSCORE", dead_key, request_id)
if not dead_score then
    -- 空闲分片共享正文可自然过期，显式删除仍须能撤销原回放。
    if mode ~= "delete" then return 0 end
    local raw = redis.call("HGET", KEYS[10], request_id)
    local staged = raw and cjson.decode(raw)
    if not staged or not staged.replay or staged.replay_source == 'uncertain'
       or redis.call("HEXISTS", payload_key, request_id) == 1 then return 0 end
end

-- 过期不能撤销尚未激活的回放。显式删除仍在本脚本内一起撤销。
if mode ~= "delete" and redis.call("HEXISTS", KEYS[10], request_id) == 1 then
    return 0
end

if mode == "delete" or mode == "expire" then
    if mode == 'expire' then
        local t = redis.call('TIME')
        local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
        if dead_ttl <= 0 or now - tonumber(dead_score) < dead_ttl then return 0 end
    else
        -- Explicit deletion cancels an accepted but not yet activated replay.
        local expected = tonumber(ARGV[7])
        local raw = redis.call('HGET', KEYS[10], request_id)
        if expected and raw then
            local staged = cjson.decode(raw)
            if staged.publish_epoch ~= expected or staged.cancelled then return 0 end
            staged.cancelled = true
            redis.call('ZADD', KEYS[11], -1, request_id)
            redis.call('HSET', KEYS[10], request_id, cjson.encode(staged))
        else
            local m = redis.call('HGET', meta_key, request_id)
            if expected and m and (cjson.decode(m).publish_epoch or 0) > expected then return 0 end
            redis.call('HDEL', KEYS[10], request_id)
            redis.call('ZREM', KEYS[11], request_id)
        end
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

    local mraw = redis.call("HGET", meta_key, request_id)
    local meta = mraw and cjson.decode(mraw) or {}
    if not meta.generation or meta.generation == "" or
       not meta.has_result or not meta.child_count or not meta.sink_count or
       (meta.has_result and redis.call('EXISTS', KEYS[9]) ~= meta.has_result) or
       (meta.child_count and redis.call('SCARD', KEYS[7]) ~= meta.child_count) or
       (meta.sink_count and redis.call('SCARD', KEYS[8]) ~= meta.sink_count) then
        return -5
    end

    if ARGV[8] == "1" then
        local staged_key = KEYS[10]
        local epoch = tonumber(ARGV[7]) or 0
        local old = redis.call("HGET", staged_key, request_id)
        if old and (tonumber(cjson.decode(old).publish_epoch) or 0) >= epoch then return 0 end
        redis.call("HSET", staged_key, request_id, cjson.encode({
            payload = redis.call("HGET", payload_key, request_id),
            priority = meta.priority or 300, max_retries = meta.max_retries or 3,
            attempts = meta.attempts or 0, last_error = meta.last_error,
            available_at = now + delay_seconds, staged_at = now, publish_epoch = epoch,
            generation = meta.generation, root_identity = meta.root_identity,
            child_count = redis.call('SCARD', KEYS[7]), sink_count = redis.call('SCARD', KEYS[8]),
            has_result = redis.call('EXISTS', KEYS[9]),
            replay = true, failed_at = dead_score, reset_attempts = reset_attempts
        }))
        if KEYS[11] and KEYS[11] ~= "" then redis.call("ZADD", KEYS[11], now, request_id) end
        return 1
    end

    redis.call("PERSIST", payload_key)
    redis.call("PERSIST", meta_key)
    redis.call("PERSIST", dead_key)

    redis.call("ZREM", dead_key, request_id)
    redis.call('HDEL', KEYS[12], request_id)
    if reset_attempts then
        meta.attempts = 0
        meta.last_error = cjson.null
    end
    local priority = tonumber(meta.priority) or 300
    redis.call("HSET", meta_key, request_id, cjson.encode(meta))

    if delay_seconds > 0 then
        redis.call("ZADD", delayed_key, now + delay_seconds, request_id)
    else
        redis.call("ZADD", ready_key, priority, request_id)
    end
    return 1
end

return 0
