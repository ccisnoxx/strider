-- Atomically record per-task commit progress (dispatched child IDs or committed pipeline IDs).
-- If lease_token is supplied, rejects stale workers whose lease no longer matches.
-- KEYS: [1] lease, [2] progress
-- ARGV: [1] request_id, [2] lease_token (empty to skip check), [3] bucket ("children"|"pipelines"), [4] entry_id

local lease_key = KEYS[1]
local progress_key = KEYS[2]

local request_id = ARGV[1]
local supplied_token = ARGV[2] or ""
local bucket = ARGV[3]
local entry_id = ARGV[4]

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

local progress_obj = { children = {}, pipelines = {} }
local progress_raw = redis.call("HGET", progress_key, request_id)
if progress_raw then
    progress_obj = cjson.decode(progress_raw)
end

local list = progress_obj[bucket]
if type(list) ~= "table" then
    list = {}
end

local exists = false
for _, v in ipairs(list) do
    if v == entry_id then
        exists = true
        break
    end
end
if not exists then
    table.insert(list, entry_id)
    progress_obj[bucket] = list
    redis.call("HSET", progress_key, request_id, cjson.encode(progress_obj))
end

return 1
