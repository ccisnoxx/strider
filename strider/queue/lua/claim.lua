-- Atomically promote due delayed tasks and claim up to N ready tasks with unique lease tokens
-- and monotonically increasing fencing tokens using Redis server TIME.
-- KEYS: [1] ready, [2] delayed, [3] processing, [4] payload, [5] lease, [6] meta, [7] fence
-- ARGV: [1] worker_id, [2] lease_seconds, [3] count, [4] token_prefix, [5] failure_run_id (empty for a tree reader)

if redis.replicate_commands then
    pcall(redis.replicate_commands)
end

local ready_key = KEYS[1]
local delayed_key = KEYS[2]
local processing_key = KEYS[3]
local payload_key = KEYS[4]
local lease_key = KEYS[5]
local meta_key = KEYS[6]
local fence_key = KEYS[7]

local worker_id = ARGV[1]
local lease_seconds = tonumber(ARGV[2]) or 60
local count = tonumber(ARGV[3]) or 1
local token_prefix = ARGV[4]

if count <= 0 then
    return {}
end

local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

-- Step 1: Promote due delayed tasks into ready preserving their original priority
local promote_limit = count * 4
local due_ids = redis.call("ZRANGEBYSCORE", delayed_key, "-inf", now, "LIMIT", 0, promote_limit)
for _, req_id in ipairs(due_ids) do
    local priority = 300
    local meta_raw = redis.call("HGET", meta_key, req_id)
    if meta_raw then
        local meta_obj = cjson.decode(meta_raw)
        if meta_obj.priority ~= nil then
            priority = tonumber(meta_obj.priority) or 300
        end
    end
    redis.call("ZREM", delayed_key, req_id)
    redis.call("ZADD", ready_key, priority, req_id)
end

-- Step 2: Claim up to `count` highest-priority (lowest score) ready tasks
local claimed_ids = redis.call("ZRANGE", ready_key, 0, count - 1)
if #claimed_ids == 0 then
    return {}
end

local lease_expires_at = now + lease_seconds
local results = {}

for idx, req_id in ipairs(claimed_ids) do
    redis.call("ZREM", ready_key, req_id)
    local payload_json = redis.call("HGET", payload_key, req_id)
    if payload_json then
        local meta_obj = { priority = 300, attempts = 0, max_retries = 3, last_error = cjson.null }
        local meta_raw = redis.call("HGET", meta_key, req_id)
        if meta_raw then
            meta_obj = cjson.decode(meta_raw)
        end

        local attempts = (tonumber(meta_obj.attempts) or 0) + 1
        meta_obj.attempts = attempts
        -- The lease decides whether a tree reader or a run counter owns failure.
        meta_obj.failure_run_id = ARGV[5] ~= "" and ARGV[5] or nil
        local priority = tonumber(meta_obj.priority) or 300
        local fencing_token = tonumber(redis.call("INCR", fence_key))

        local lease_token = token_prefix .. ":" .. tostring(idx) .. ":" .. tostring(attempts)
        local attempt_id = req_id .. ":attempt_" .. tostring(attempts)

        local lease_obj = {
            request_id = req_id,
            worker_id = worker_id,
            lease_token = lease_token,
            attempt_id = attempt_id,
            attempt = attempts,
            fencing_token = fencing_token,
            lease_expires_at = lease_expires_at,
            priority = priority
        }
        local lease_json = cjson.encode(lease_obj)

        redis.call("HSET", meta_key, req_id, cjson.encode(meta_obj))
        redis.call("ZADD", processing_key, lease_expires_at, req_id)
        redis.call("HSET", lease_key, req_id, lease_json)

        table.insert(results, { req_id, lease_json, payload_json })
    end
end

return results
