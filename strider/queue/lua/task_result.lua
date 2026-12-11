-- Atomically save/fetch an immutable TaskResult snapshot or reset sink progress under lease ownership.
-- KEYS: [1] lease, [2] progress_result_key, [3] progress_sinks_key, [4] optional progress_children_key
-- ARGV:
--   mode="save":  [1] "save", [2] request_id, [3] lease_token, [4] result_json, [5] overwrite ("1"|"0"), [6] progress_ttl_seconds
--   mode="reset": [1] "reset", [2] request_id, [3] lease_token

local lease_key = KEYS[1]
local result_key = KEYS[2]
local sinks_key = KEYS[3]
local children_key = KEYS[4]

local mode = ARGV[1]
local request_id = ARGV[2]
local supplied_token = ARGV[3] or ""

if supplied_token ~= "" then
    local lease_raw = redis.call("HGET", lease_key, request_id)
    if not lease_raw then
        return { "stale", "" }
    end
    local lease_obj = cjson.decode(lease_raw)
    if lease_obj.lease_token ~= supplied_token then
        return { "stale", "" }
    end
end

if mode == "reset" then
    if children_key and children_key ~= "" then
        local child_count = tonumber(redis.call("SCARD", children_key)) or 0
        if child_count > 0 then
            return { "has_children", tostring(child_count) }
        end
    end
    redis.call("DEL", sinks_key)
    redis.call("DEL", result_key)
    return { "reset", "" }
end

if mode == "save" then
    local result_json = ARGV[4] or ""
    local overwrite = ARGV[5] == "1"
    local progress_ttl = tonumber(ARGV[6]) or 0

    local existing = redis.call("GET", result_key)
    if existing and not overwrite then
        return { "exists", existing }
    end

    if progress_ttl > 0 then
        local ttl_ms = math.max(1, math.ceil(progress_ttl * 1000))
        redis.call("PSETEX", result_key, ttl_ms, result_json)
    else
        redis.call("SET", result_key, result_json)
    end
    return { "saved", result_json }
end

return { "error", "unknown_mode" }
