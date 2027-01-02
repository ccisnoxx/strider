-- Atomically renew an active lease only if lease_token matches, using Redis server TIME.
-- KEYS: [1] processing, [2] lease
-- ARGV: [1] request_id, [2] lease_token, [3] lease_seconds (empty = verify only)

if redis.replicate_commands then
    pcall(redis.replicate_commands)
end

local processing_key = KEYS[1]
local lease_key = KEYS[2]

local request_id = ARGV[1]
local supplied_token = ARGV[2]
local verify_only = ARGV[3] == ""

local lease_obj, _, now = worker_lease(lease_key, request_id, supplied_token, verify_only and 'verify')
if not lease_obj then return 0 end
if verify_only then return 1 end
local new_expires_at = now + tonumber(ARGV[3])
lease_obj.lease_expires_at = new_expires_at

redis.call("ZADD", processing_key, new_expires_at, request_id)
redis.call("HSET", lease_key, request_id, cjson.encode(lease_obj))

return 1
