-- Atomically reap expired leases (processing score <= Redis server TIME) to delayed/ready or dead letter.
-- Clears lease metadata so stale workers' ack/renew/nack calls are guaranteed to fail.
-- KEYS: [1] ready, [2] delayed, [3] processing, [4] lease, [5] meta, [6] dead, [7] payload, [8] uncertain,
--       [9] delivery receipts, [10] run outcomes
-- ARGV: [1] retry_delay_seconds, [2] limit, [3] dead_letter_ttl_seconds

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

local retry_delay = tonumber(ARGV[1]) or 0
local limit = tonumber(ARGV[2]) or 100
local dead_ttl = tonumber(ARGV[3]) or 0

local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

local expired_ids = redis.call("ZRANGEBYSCORE", processing_key, "-inf", now, "LIMIT", 0, limit)
local requeued = 0
local dead = 0
local dead_ids = {}

for _, req_id in ipairs(expired_ids) do
    local lease_raw = redis.call('HGET', lease_key, req_id)
    local lease_obj = lease_raw and cjson.decode(lease_raw) or {}
    redis.call("ZREM", processing_key, req_id)
    redis.call("HDEL", lease_key, req_id)

    local meta_obj = { priority = 300, attempts = 1, max_retries = 3, last_error = "lease_expired" }
    local meta_raw = redis.call("HGET", meta_key, req_id)
    if meta_raw then
        meta_obj = cjson.decode(meta_raw)
    end
    meta_obj.last_error = "lease_expired"

    local attempts = tonumber(meta_obj.attempts) or 1
    local max_retries = tonumber(meta_obj.max_retries) or 3
    local priority = tonumber(meta_obj.priority) or 300

    redis.call("HSET", meta_key, req_id, cjson.encode(meta_obj))

    if attempts > max_retries then
        redis.call("ZADD", dead_key, now, req_id)
        redis.call('HSET', KEYS[9], req_id, cjson.encode({
            result_ref = record_outcome(KEYS[10], payload_key, req_id, meta_obj, 'dead', lease_obj.lease_token or ''),
            state = 'dead', root_identity = meta_obj.root_identity,
            generation = meta_obj.generation, publish_epoch = tonumber(meta_obj.publish_epoch) or 0,
            lease_token = lease_obj.lease_token or '', failed_at = now, tree_pending = true,
            coordinator_pending = (tonumber(meta_obj.publish_epoch) or 0) > 0
        }))
        dead = dead + 1
        table.insert(dead_ids, req_id)
    elseif retry_delay > 0 then
        redis.call("ZADD", delayed_key, now + retry_delay, req_id)
        requeued = requeued + 1
    else
        redis.call("ZADD", ready_key, priority, req_id)
        requeued = requeued + 1
    end
end

if dead > 0 and dead_ttl > 0 then
    local active = tonumber(redis.call("ZCARD", ready_key))
        + tonumber(redis.call("ZCARD", delayed_key))
        + tonumber(redis.call("ZCARD", processing_key))
    local uncertain = (uncertain_key and uncertain_key ~= "")
        and tonumber(redis.call("ZCARD", uncertain_key)) or 0
    if active == 0 and uncertain == 0 and tonumber(redis.call("ZCARD", dead_key)) > 0 then
        local ttl_ms = math.max(1, math.ceil(dead_ttl * 1000))
        redis.call("PEXPIRE", dead_key, ttl_ms)
        if payload_key and payload_key ~= "" then
            redis.call("PEXPIRE", payload_key, ttl_ms)
        end
        redis.call("PEXPIRE", meta_key, ttl_ms)
    end
end

return { requeued, dead, dead_ids }
