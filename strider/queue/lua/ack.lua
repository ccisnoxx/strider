-- Atomically acknowledge a completed task only if lease_token matches.
-- Cleans processing, lease, payload, meta, per-task progress keys, and records completed tombstone.
-- KEYS: [1] processing, [2] lease, [3] payload, [4] meta, [5] progress_children,
--       [6] progress_sinks, [7] progress_result, [8] completed, [9] ready, [10] delayed, [11] dead, [12] uncertain,
--       [13] tombstone_evictions, [14] acknowledged epochs, [15] completed root, [16] pending root ACKs,
--       [17] run outcomes, [18] eviction baseline
-- ARGV: [1] request_id, [2] lease_token, [3] tombstone_ttl_seconds, [4] max_completed_tombstones, [5] dead_letter_ttl_seconds
--       [6] member grant, [7] require frozen output, [8] retain output after ACK (default yes)

if redis.replicate_commands then
    pcall(redis.replicate_commands)
end

local processing_key = KEYS[1]
local lease_key = KEYS[2]
local payload_key = KEYS[3]
local meta_key = KEYS[4]
local progress_children_key = KEYS[5]
local progress_sinks_key = KEYS[6]
local progress_result_key = KEYS[7]
local completed_key = KEYS[8]
local ready_key = KEYS[9]
local delayed_key = KEYS[10]
local dead_key = KEYS[11]
local uncertain_key = KEYS[12]
local evictions_key = KEYS[13]

local request_id = ARGV[1]
local supplied_token = ARGV[2]
local tombstone_ttl = tonumber(ARGV[3]) or 0
local max_tombstones = tonumber(ARGV[4]) or 0
local dead_ttl = tonumber(ARGV[5]) or 0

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

local meta_raw = redis.call('HGET', meta_key, request_id)
local meta = meta_raw and cjson.decode(meta_raw)
local epoch = meta and tonumber(meta.publish_epoch) or 0
local root = meta and meta.root_identity
local binding = ack_member(19, ARGV[6], now)
if binding == false or (not binding and lease_obj.cooperation) then return 0 end
local evidence = nil
if binding then
    local score = tonumber(redis.call('ZSCORE', processing_key, request_id))
    if binding.seal ~= '' or binding.member ~= lease_obj.cooperation
        or not score or score <= now or type(lease_obj.lease_expires_at) ~= 'number' or lease_obj.lease_expires_at <= now
        or not valid_ack_origin(supplied_token, lease_obj.attempt, lease_obj.fencing_token)
        or not meta or not meta.generation or meta.generation == '' or meta.generation ~= lease_obj.generation
        or lease_obj.request_id ~= request_id or lease_obj.attempt ~= meta.attempts then return 0 end
    local payload = redis.call('HGET', payload_key, request_id)
    if not payload or meta.cooperation_claim ~= ack_claim(lease_obj, payload) then return 0 end
    local body = cjson.decode(payload)
    if body.run_id ~= binding.runtime or body.request_id ~= request_id then return 0 end
    local ref = #binding.runtime .. ':' .. binding.runtime .. ':' .. meta.generation .. ':' .. request_id
    if redis.call('SISMEMBER', KEYS[21], ref) == 1 then return 0 end
    local previous = redis.call('HGET', KEYS[17], ref)
    if previous and cjson.decode(previous).state == 'succeeded' then return 0 end
    evidence = {member=binding.member, index=binding.index, attempt=lease_obj.attempt,
                fence=lease_obj.fencing_token, position=binding.count+1,
                previous=binding.tail, digest=binding.digest}
    if meta.cooperation_input and not meta.cooperation_seed then return 0 end
    if meta.cooperation_seed then
        local seed = redis.call('HGET', KEYS[22], meta.cooperation_seed)
        if not seed or meta.cooperation_input ~= redis.sha1hex(cjson.encode({
                meta.generation, meta.cooperation_seed, seed, payload, binding.dataset
            })) or cjson.decode(seed)[1] ~= request_id
            or redis.call('HGET', KEYS[22], 'id:' .. request_id) ~= meta.cooperation_seed then return 0 end
        evidence.seed = meta.cooperation_seed
        evidence.seed_digest = redis.sha1hex(seed)
    end
    -- Lua 出错不会自动撤销已写数据，完成全部原队列变更前禁止封存残缺结果。
    redis.call('HSET', KEYS[20], 'pending', ref)
end
local output = meta and meta.output
if ARGV[7] == '1' or output then
    if binding or not output or meta.generation ~= lease_obj.generation
        or output.fences[#output.fences] ~= lease_obj.fencing_token then return 0 end
    if ARGV[7] == '1' and ARGV[8] == '0' then
        -- 完成前仍校验原代与围栏。已使用 v1 的运行不可混入无证明结果。
        if redis.call('GET', KEYS[18]) == '1:output:v1' then return 0 end
        output = nil
    else
        output.score = string.format("%.17g", now)
    end
end
local result_ref = record_outcome(KEYS[17], payload_key, request_id, meta, 'succeeded', supplied_token, evidence, output)
if meta and meta.output and result_ref == '' then return 0 end
if output then
    redis.call('HSET', KEYS[17], 'output:' .. request_id, result_ref)
    -- 完成索引不能在结果丢失后被解释为旧版。缺失的容量基线绝不可补造。
    if redis.call('GET', KEYS[18]) == '1' then redis.call('SET', KEYS[18], '1:output:v1') end
end
if epoch and epoch > 0 then
    redis.call('HSET', KEYS[14], request_id, tostring(epoch))
elseif root and root ~= '' then
    -- A tree ACK is owed even if ordinary duplicate suppression is disabled.
    redis.call('HSET', KEYS[16], request_id, root)
end

redis.call("ZREM", processing_key, request_id)
redis.call("HDEL", lease_key, request_id)
redis.call("HDEL", payload_key, request_id)
redis.call("HDEL", meta_key, request_id)
if progress_children_key and progress_children_key ~= "" then
    redis.call("DEL", progress_children_key)
end
if progress_sinks_key and progress_sinks_key ~= "" then
    redis.call("DEL", progress_sinks_key)
end
if progress_result_key and progress_result_key ~= "" then
    redis.call("DEL", progress_result_key)
end

if completed_key and completed_key ~= "" and tombstone_ttl > 0 then
    if root and root ~= "" then
        redis.call('SET', KEYS[15], root, 'PX', math.ceil(tombstone_ttl * 1000))
    else
        redis.call('DEL', KEYS[15])
    end
    redis.call("ZADD", completed_key, now, request_id)
    redis.call("ZREMRANGEBYSCORE", completed_key, "-inf", now - tombstone_ttl)
    if max_tombstones > 0 then
        local total = tonumber(redis.call("ZCARD", completed_key))
        if total > max_tombstones then
            local evicted = tonumber(redis.call("ZREMRANGEBYRANK", completed_key, 0, total - max_tombstones - 1)) or 0
            if evicted > 0 and evictions_key and evictions_key ~= "" then
                -- 保留原有增量遥测，丢键后不得再把局部计数当作累计值。
                if not redis.call("GET", evictions_key) then redis.call("DEL", KEYS[18]) end
                redis.call("INCRBY", evictions_key, evicted)
            end
        end
    end
    redis.call("PEXPIRE", completed_key, math.max(1, math.ceil(tombstone_ttl * 1000)))
end

if dead_ttl > 0 and ready_key and delayed_key and dead_key then
    local active = tonumber(redis.call("ZCARD", ready_key))
        + tonumber(redis.call("ZCARD", delayed_key))
        + tonumber(redis.call("ZCARD", processing_key))
    local uncertain = (uncertain_key and uncertain_key ~= "")
        and tonumber(redis.call("ZCARD", uncertain_key)) or 0
    if active == 0 and uncertain == 0 and tonumber(redis.call("ZCARD", dead_key)) > 0 then
        local ttl_ms = math.max(1, math.ceil(dead_ttl * 1000))
        redis.call("PEXPIRE", dead_key, ttl_ms)
        redis.call("PEXPIRE", payload_key, ttl_ms)
        redis.call("PEXPIRE", meta_key, ttl_ms)
    end
end

if binding then
    local raw = redis.call('HGET', KEYS[17], result_ref)
    redis.call('SADD', KEYS[21], result_ref)
    if evidence.seed then redis.call('HINCRBY', KEYS[20], 'roots', 1) end
    redis.call('HSET', KEYS[20], 'count', binding.count + 1, 'tail', result_ref, 'digest', ack_digest(result_ref, raw))
    redis.call('HDEL', KEYS[20], 'pending')
end
return 1
