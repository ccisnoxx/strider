-- Atomically record per-task commit progress in an O(1) Redis Set with bounded cardinality & TTL.
-- If lease_token is supplied, rejects stale workers whose lease no longer matches.
-- Returns: 1 = recorded/present, 0 = stale lease, -1 = max_entries exceeded
-- KEYS: [1] lease, [2] progress_set_key
-- ARGV: [1] request_id, [2] lease_token (empty to skip check), [3] entry_id, [4] max_entries, [5] progress_ttl_seconds

local lease_key = KEYS[1]
local progress_set_key = KEYS[2]

local request_id = ARGV[1]
local supplied_token = ARGV[2] or ""
local entry_id = ARGV[3]
local max_entries = tonumber(ARGV[4]) or 0
local progress_ttl = tonumber(ARGV[5]) or 0

if supplied_token ~= "" then
    local lease_raw = redis.call("HGET", lease_key, request_id)
    if not lease_raw then
        return 0
    end
    local lease_obj = cjson.decode(lease_raw)
    if lease_obj.lease_token ~= supplied_token then
        return 0
    end
end

local ttl_ms = 0
if progress_ttl > 0 then
    ttl_ms = math.max(1, math.ceil(progress_ttl * 1000))
end

if redis.call("SISMEMBER", progress_set_key, entry_id) == 1 then
    if ttl_ms > 0 then
        redis.call("PEXPIRE", progress_set_key, ttl_ms)
    end
    return 1
end

if max_entries > 0 and tonumber(redis.call("SCARD", progress_set_key)) >= max_entries then
    return -1
end

redis.call("SADD", progress_set_key, entry_id)
mark_progress(KEYS[3], request_id, ARGV[6], redis.call("SCARD", progress_set_key))
if ttl_ms > 0 then
    redis.call("PEXPIRE", progress_set_key, ttl_ms)
end

return 1
