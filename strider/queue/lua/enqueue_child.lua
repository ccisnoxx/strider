-- Atomically verify parent lease, enqueue a deterministic child request, and record parent progress
-- in a SINGLE Lua execution (eliminates crash/stale-lease window between child enqueue & progress).
-- Returns:
--   1  = child enqueued & recorded in parent_children_set
--   2  = idempotent skip (already in parent_children_set, or child already active/completed)
--   0  = parent lease missing or stale (no child enqueued, no progress updated)
--  -1  = queue full (max_queue_size reached)
--  -2  = max_children_per_task exceeded
-- KEYS: [1] ready, [2] delayed, [3] payload, [4] meta, [5] processing, [6] completed, [7] dead,
--       [8] lease, [9] parent_children_set, [10..11] staged + timestamp,
--       [12..14] failure, ACK epoch, prior failures, [15..17] child progress, [18] pending root ACKs
-- ARGV: [1] parent_request_id, [2] parent_lease_token, [3] child_request_id, [4] child_payload_json,
--       [5] priority, [6] delay_seconds, [7] max_retries, [8] max_queue_size,
--       [9] max_children_per_task, [10] tombstone_ttl_seconds, [11] progress_ttl_seconds, [12] generation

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
local lease_key = KEYS[8]
local parent_children_key = KEYS[9]
local staged_key = KEYS[10] or ""
local staged_ts_key = KEYS[11] or ""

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

-- Step 1: Verify parent lease ownership before mutating queue or progress
if supplied_token ~= "" then
    local lease_raw = redis.call("HGET", lease_key, parent_request_id)
    if not lease_raw then
        return 0
    end
    local lease_obj = cjson.decode(lease_raw)
    if lease_obj.lease_token ~= supplied_token then
        return 0
    end
end

local progress_ttl_ms = 0
if progress_ttl > 0 then
    progress_ttl_ms = math.max(1, math.ceil(progress_ttl * 1000))
end

-- Step 2: Fast O(1) idempotent skip if child was already recorded on parent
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

-- Step 3: If child already exists (active/dead) or completed (tombstone), record progress & skip
local already_exists = redis.call("HEXISTS", payload_key, child_request_id) == 1
    or redis.call("HEXISTS", KEYS[18], child_request_id) == 1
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
    record_child(meta_key, parent_request_id, parent_children_key, child_request_id)
    if progress_ttl_ms > 0 then
        redis.call("PEXPIRE", parent_children_key, progress_ttl_ms)
    end
    return 2
end

-- Step 4: Enforce max_queue_size backlog cap before inserting child
if max_queue_size > 0 then
    local active = tonumber(redis.call("ZCARD", ready_key))
        + tonumber(redis.call("ZCARD", delayed_key))
        + tonumber(redis.call("ZCARD", processing_key))
    if staged_key ~= "" then
        local staged_n = tonumber(redis.call("HLEN", staged_key)) or 0
        if redis.call("HEXISTS", staged_key, child_request_id) == 1 then
            staged_n = math.max(0, staged_n - 1)
        end
        active = active + staged_n
    end
    if active >= max_queue_size then
        return -1
    end
end

if staged_key ~= "" then
    redis.call("HDEL", staged_key, child_request_id)
end
if staged_ts_key ~= "" then
    redis.call("ZREM", staged_ts_key, child_request_id)
end

redis.call("PERSIST", payload_key)
begin_generation(child_request_id, KEYS[12], KEYS[14], KEYS[15], KEYS[16], KEYS[17], KEYS[19])
redis.call('HDEL', KEYS[13], child_request_id)
redis.call("PERSIST", meta_key)
if dead_key and dead_key ~= "" then
    redis.call("PERSIST", dead_key)
end

local meta_obj = {
    child_count = 0, sink_count = 0, has_result = 0,
    generation = ARGV[12],
    root_identity = ARGV[13],
    priority = priority,
    attempts = 0,
    max_retries = max_retries,
    last_error = cjson.null
}

redis.call("HSET", payload_key, child_request_id, child_payload_json)
redis.call("HSET", meta_key, child_request_id, cjson.encode(meta_obj))
if delay_seconds > 0 then
    redis.call("ZADD", delayed_key, now + delay_seconds, child_request_id)
else
    redis.call("ZADD", ready_key, priority, child_request_id)
end

record_child(meta_key, parent_request_id, parent_children_key, child_request_id)
if progress_ttl_ms > 0 then
    redis.call("PEXPIRE", parent_children_key, progress_ttl_ms)
end

return 1
