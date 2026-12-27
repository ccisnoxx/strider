-- Atomically renew an active lease only if lease_token matches, using Redis server TIME.
-- KEYS: [1] processing, [2] lease
-- ARGV: [1] request_id, [2] lease_token, [3] lease_seconds

if redis.replicate_commands then
    pcall(redis.replicate_commands)
end

local processing_key = KEYS[1]
local lease_key = KEYS[2]

local request_id = ARGV[1]
local supplied_token = ARGV[2]
local lease_seconds = tonumber(ARGV[3]) or 60

local lease_raw = redis.call("HGET", lease_key, request_id)
if not lease_raw then
    return 0
end

local lease_obj = cjson.decode(lease_raw)
if lease_obj.lease_token ~= supplied_token then
    return 0
end

local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
if lease_obj.cooperation and (lease_obj.lease_expires_at <= now
    or (tonumber(redis.call('ZSCORE', processing_key, request_id)) or 0) <= now) then return 0 end
local new_expires_at = now + lease_seconds
lease_obj.lease_expires_at = new_expires_at

redis.call("ZADD", processing_key, new_expires_at, request_id)
redis.call("HSET", lease_key, request_id, cjson.encode(lease_obj))

return 1
