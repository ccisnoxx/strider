-- Atomically acknowledge a completed task only if lease_token matches.
-- Cleans processing, lease, payload, meta, and per-task commit progress.
-- KEYS: [1] processing, [2] lease, [3] payload, [4] meta, [5] progress
-- ARGV: [1] request_id, [2] lease_token

local processing_key = KEYS[1]
local lease_key = KEYS[2]
local payload_key = KEYS[3]
local meta_key = KEYS[4]
local progress_key = KEYS[5]

local request_id = ARGV[1]
local supplied_token = ARGV[2]

local lease_raw = redis.call("HGET", lease_key, request_id)
if not lease_raw then
    return 0
end

local lease_obj = cjson.decode(lease_raw)
if lease_obj.lease_token ~= supplied_token then
    return 0
end

redis.call("ZREM", processing_key, request_id)
redis.call("HDEL", lease_key, request_id)
redis.call("HDEL", payload_key, request_id)
redis.call("HDEL", meta_key, request_id)
if progress_key then
    redis.call("HDEL", progress_key, request_id)
end

return 1
