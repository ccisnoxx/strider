-- Atomically renew an active lease only if lease_token matches.
-- KEYS: [1] processing, [2] lease
-- ARGV: [1] request_id, [2] lease_token, [3] now, [4] lease_seconds

local processing_key = KEYS[1]
local lease_key = KEYS[2]

local request_id = ARGV[1]
local supplied_token = ARGV[2]
local now = tonumber(ARGV[3])
local lease_seconds = tonumber(ARGV[4])

local lease_raw = redis.call("HGET", lease_key, request_id)
if not lease_raw then
    return 0
end

local lease_obj = cjson.decode(lease_raw)
if lease_obj.lease_token ~= supplied_token then
    return 0
end

local new_expires_at = now + lease_seconds
lease_obj.lease_expires_at = new_expires_at

redis.call("ZADD", processing_key, new_expires_at, request_id)
redis.call("HSET", lease_key, request_id, cjson.encode(lease_obj))

return 1
