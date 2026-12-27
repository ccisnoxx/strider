-- Atomically save/fetch an immutable TaskResult snapshot or reset sink progress under lease ownership.
-- KEYS: [1] lease, [2] progress_result_key, [3] progress_sinks_key, [4] progress_children_key, [5] meta
-- ARGV:
--   mode="read":  [1] "read", [2] request_id, [3] lease_token, [4] generation
--   mode="save":  [1] "save", [2] request_id, [3] lease_token, [4] result_json, [5] overwrite ("1"|"0"), [6] progress_ttl_seconds
--   mode="selection": [1] "selection", [2] request_id, [3] lease_token, [4] generation, [5] pending, [6] selection_id
--   mode="reset": [1] "reset", [2] request_id, [3] lease_token

local lease_key = KEYS[1]
local result_key = KEYS[2]
local sinks_key = KEYS[3]
local children_key = KEYS[4]

local mode = ARGV[1]
local request_id = ARGV[2]
local supplied_token = ARGV[3] or ""

local lease_obj
if supplied_token ~= "" or mode == "read" or mode == "selection" then
    local lease_raw = redis.call("HGET", lease_key, request_id)
    if not lease_raw then
        return { "stale", "" }
    end
    lease_obj = cjson.decode(lease_raw)
    if lease_obj.lease_token ~= supplied_token then
        return { "stale", "" }
    end
end

if mode == "read" or mode == "selection" then
    -- 一次取齐同代证据。分开读取结果和进度可能跨过 TTL。
    local meta = redis.call('HGET', KEYS[5], request_id)
    if not meta then return {'metadata'} end
    meta = cjson.decode(meta)
    if meta.attempts ~= lease_obj.attempt then return {'attempt'} end
    if (meta.generation or '') ~= ARGV[4] or (lease_obj.generation or '') ~= ARGV[4] then
        return {'generation'}
    end
    if meta.selection_owner and meta.selection_owner.token ~= supplied_token then
        return {'unconfirmed selection'}
    end
    local result = redis.call('GET', result_key)
    if mode == "selection" then
        if meta.selection_owner and meta.selection_owner.id ~= ARGV[6] then return {'stale'} end
        if ARGV[5] == "1" then
            if result then return {'ok'} end
            meta.selection_owner = {token=supplied_token, id=ARGV[6]}
        else
            meta.selection_owner = nil
        end
        redis.call('HSET', KEYS[5], request_id, cjson.encode(meta))
        return {'ok'}
    end
    local children = redis.call('SMEMBERS', children_key)
    local sinks = redis.call('SMEMBERS', sinks_key)
    if ARGV[4] ~= '' then
        -- 早期带代次的完整快照没有计数。只允许消费方核实无目标写入且子集合齐全的样本。
        if meta.has_result == nil and meta.child_count == nil and meta.sink_count == nil
                and result and #children > 0 and #sinks == 0 then
            return {'legacy_children', result, children, sinks}
        end
        if meta.has_result ~= (result and 1 or 0) then return {'result'} end
        if meta.child_count ~= #children then return {'children'} end
        if meta.sink_count ~= #sinks then return {'sinks'} end
    elseif (lease_obj.attempt ~= 1 or meta.has_result or meta.child_count or meta.sink_count)
            and not result and #children == 0 and #sinks == 0 then
        -- 旧版首次领取可无进度。重领没有代次和证据时不能推定为首次执行。
        return {'unbound generation'}
    end
    return {'ok', result, children, sinks}
end

if mode == "reset" then
    if children_key and children_key ~= "" then
        local child_count = tonumber(redis.call("SCARD", children_key)) or 0
        local raw = redis.call('HGET', KEYS[5], request_id)
        if (not raw and supplied_token ~= '') or (raw and cjson.decode(raw).child_count ~= child_count) then
            return { "missing_children", "" }
        end
        if child_count > 0 then
            return { "has_children", tostring(child_count) }
        end
    end
    redis.call("DEL", sinks_key)
    redis.call("DEL", result_key)
    mark_progress(KEYS[5], request_id, 'reset')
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

    -- 回读为空与实际保存之间，其他持有同一令牌的执行者可能已提交，甚至结果已经过期。
    local meta_raw = redis.call("HGET", KEYS[5], request_id)
    local meta = meta_raw and cjson.decode(meta_raw)
    if lease_obj then
        if not meta or (not overwrite and (meta.has_result or 0) ~= 0) then
            return {"conflict", ""}
        end
        if meta.selection_owner and (meta.selection_owner.token ~= supplied_token
            or meta.attempts ~= lease_obj.attempt
            or (meta.generation or '') ~= (lease_obj.generation or '')
            or (meta.child_count or 0) ~= 0 or (meta.sink_count or 0) ~= 0
            or redis.call("EXISTS", children_key, sinks_key) > 0) then
            return {"conflict", ""}
        end
    end
    if progress_ttl > 0 then
        local ttl_ms = math.max(1, math.ceil(progress_ttl * 1000))
        redis.call("PSETEX", result_key, ttl_ms, result_json)
    else
        redis.call("SET", result_key, result_json)
    end
    if meta then
        meta.selection_owner = nil
        meta.has_result = 1
        redis.call("HSET", KEYS[5], request_id, cjson.encode(meta))
    end
    return { "saved", result_json }
end

return { "error", "unknown_mode" }
