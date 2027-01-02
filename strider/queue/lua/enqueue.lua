-- Atomically enqueue a task into payload/meta and either ready or delayed ZSET.
-- Uses Redis server TIME, honors completed tombstones, and enforces max_queue_size atomically.
-- Returns: 1 = inserted, 0 = duplicate active/dead/completed request_id, -1 = queue full
-- KEYS: [1] ready, [2] delayed, [3] payload, [4] meta, [5] processing, [6] completed, [7] dead,
--       [8..9] staged + timestamp, [10..12] failure, ACK epoch, prior failures,
--       [13..15] children, sinks, result, [16] pending root ACKs, [17] receipt version
-- ARGV: [1] request_id, [2] payload_json, [3] priority, [4] delay_seconds, [5] max_retries, [6] max_queue_size, [7] tombstone_ttl_seconds,
--       [8] generation, [9] root identity, [10] expected version or empty

if redis.replicate_commands then
    pcall(redis.replicate_commands)
end

local ready_key = KEYS[1]
local delayed_key = KEYS[2]
local payload_key = KEYS[3]
local meta_key = KEYS[4]
local processing_key = KEYS[5]
local completed_key = KEYS[6]
local dead_key = KEYS[7]
local staged_key = KEYS[8] or ""
local staged_ts_key = KEYS[9] or ""

local request_id = ARGV[1]
local payload_json = ARGV[2]
local priority = tonumber(ARGV[3]) or 300
local delay_seconds = tonumber(ARGV[4]) or 0
local max_retries = tonumber(ARGV[5]) or 3
local max_queue_size = tonumber(ARGV[6]) or 0
local tombstone_ttl = tonumber(ARGV[7]) or 0

local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

-- 恢复种子与真实入队共用脚本。一个位置和一个 ID 只能绑定一次。
-- ARGV[11..17] 为位置、证明、期限、代次、数据集、投种代次、已证前缀，随后是执行授权和协作标记。
-- 已有位置交给调用方核实正文与队列现状，普通重复不能冒充成功。
-- 普通入队（包括 Outbox 延后子请求）也要查权，旧队列实例不能绕过已冻结的运行。
local seeds = ARGV[12] and KEYS[18]
local cooperative = ARGV[19] == '1'
if not seeds then
    local member = ack_member(18, ARGV[11], now)
    if member == false or (member and member.seal ~= '') then return -3 end
else
    local generation = redis.call('HGET', seeds, 'generation')
    if now >= tonumber(ARGV[13]) or redis.call('PTTL', seeds) ~= -1
        or not generation or (ARGV[16] ~= '' and generation ~= ARGV[16])
        or redis.call('HGET', seeds, 'dataset') ~= ARGV[15] then
        return -3
    end
    -- 同一 Redis 库内在可见性边界再次检查所有权。异库只兑现未超期的冻结意图。
    if cooperative then
        if not cooperation_ready(KEYS[21], seeds, cjson.decode(ARGV[18]), 24) then return -3 end
    elseif redis.call('EXISTS', KEYS[21], KEYS[22], KEYS[23]) ~= 0 then
        return -3
    elseif ARGV[18] ~= '' then
        local grant = ARGV[20] and {seed=true, write=cjson.decode(ARGV[20])}
        if not recovery_authorized(seeds, KEYS[20], KEYS[19], KEYS[24], KEYS[25], KEYS[26], ARGV[18], now, grant) then return -3 end
    elseif redis.call('EXISTS', KEYS[20]) ~= 0 or redis.call('HEXISTS', seeds, 'binding') == 1 then return -3 end
    if KEYS[19] and KEYS[19] ~= seeds then
        local owner = redis.call('GET', KEYS[19])
        if not owner then return -3 end
        local rec = cjson.decode(owner)
        if rec.status ~= 'running' or rec.owner_epoch ~= tonumber(ARGV[14])
            or rec.activation_stage ~= 'activated' or rec.launch_pending or rec.termination_unverified
            or rec.terminal_receipt ~= cjson.null or rec.seed_complete or rec.seed_generation ~= generation
            or rec.termination_fenced_epoch >= rec.owner_epoch or rec.exit_proof_json
            or (tonumber(rec.owner_lease_expires_at) or 0) <= now
            or rec.seed_dataset ~= ARGV[15] or rec.seed_verified ~= tonumber(ARGV[11])
            or rec.seed_intent ~= cjson.decode(ARGV[12])[2] then return -3 end
    end
    if not cooperative and ARGV[18] ~= '' and not matches_prefix(
            tonumber(redis.call('HGET', seeds, 'count')), redis.call('HGET', seeds, 'prefix'),
            tonumber(ARGV[11]), ARGV[17], cjson.decode(ARGV[12])[2]) then return -3 end
    if redis.call('HEXISTS', seeds, ARGV[11]) == 1 then return 0 end
    -- 普通重发会清除旧 epoch，恢复投种不可覆盖尚未核销的发布回执。
    if redis.call('HEXISTS', KEYS[11], request_id) == 1 then return -3 end
    local width = (not cooperative and ARGV[18] ~= '') and 5 + redis.call('HEXISTS', seeds, 'witness_cursor') or 3
    if redis.call('HEXISTS', seeds, 'id:' .. request_id) == 1
        or redis.call('HLEN', seeds) ~= width + tonumber(ARGV[11]) * 2
        or redis.call('HGET', seeds, 'count') ~= ARGV[11]
        or redis.call('ZSCORE', completed_key, request_id)
        or redis.call('HEXISTS', staged_key, request_id) == 1 then return 0 end
end

if ARGV[10] ~= '' then
    if (redis.call('GET', KEYS[17]) or '0') ~= ARGV[10] then return -2 end
    local failure = redis.call('HGET', KEYS[10], request_id)
    if failure and ARGV[9] ~= '' then
        local receipt = cjson.decode(failure)
        if receipt.tree_pending and receipt.root_identity == ARGV[9] then return 0 end
    end
    if ARGV[9] ~= '' and redis.call('HEXISTS', KEYS[12], string.len(request_id) .. ':' .. request_id .. ARGV[9]) == 1 then
        return 0
    end
end

-- Reject duplicate active/dead request_id so payloads are never silently overwritten
if redis.call("HEXISTS", payload_key, request_id) == 1 or redis.call("HEXISTS", KEYS[16], request_id) == 1 then
    return 0
end

-- Reject already-completed request_id while its tombstone is active (tombstone_ttl <= 0 disables tombstones)
if tombstone_ttl > 0 and completed_key and completed_key ~= "" then
    local completed_at = redis.call("ZSCORE", completed_key, request_id)
    if completed_at then
        if (now - tonumber(completed_at)) < tombstone_ttl then
            return 0
        else
            redis.call("ZREM", completed_key, request_id)
        end
    end
end

if max_queue_size > 0 then
    local active = tonumber(redis.call("ZCARD", ready_key))
        + tonumber(redis.call("ZCARD", delayed_key))
    if processing_key and processing_key ~= "" then
        active = active + tonumber(redis.call("ZCARD", processing_key))
    end
    if staged_key ~= "" then
        local staged_n = tonumber(redis.call("HLEN", staged_key)) or 0
        if redis.call("HEXISTS", staged_key, request_id) == 1 then
            staged_n = math.max(0, staged_n - 1)
        end
        active = active + staged_n
    end
    if active >= max_queue_size then
        return -1
    end
end

if staged_key ~= "" then
    redis.call("HDEL", staged_key, request_id)
end
if staged_ts_key ~= "" then
    redis.call("ZREM", staged_ts_key, request_id)
end

-- Clear any idle dead-letter TTL on shared storage keys now that active work is enqueued
begin_generation(request_id, KEYS[10], KEYS[12], KEYS[13], KEYS[14], KEYS[15], KEYS[17])
redis.call('HDEL', KEYS[11], request_id)
redis.call("PERSIST", payload_key)
redis.call("PERSIST", meta_key)
if dead_key and dead_key ~= "" then
    redis.call("PERSIST", dead_key)
end

local meta_obj = {
    child_count = 0, sink_count = 0, has_result = 0,
    generation = ARGV[8],
    cooperation_seed = cooperative and ARGV[11] or nil,
    cooperation_input = cooperative and redis.sha1hex(cjson.encode({
        ARGV[8], ARGV[11], ARGV[12], payload_json, ARGV[15]
    })) or nil,
    root_identity = ARGV[9],
    priority = priority,
    attempts = 0,
    max_retries = max_retries,
    last_error = cjson.null
}

redis.call("HSET", payload_key, request_id, payload_json)
redis.call("HSET", meta_key, request_id, cjson.encode(meta_obj))

if delay_seconds > 0 then
    redis.call("ZADD", delayed_key, now + delay_seconds, request_id)
else
    redis.call("ZADD", ready_key, priority, request_id)
end

if seeds then
    if not cooperative and ARGV[18] ~= '' then
        redis.call('HSET', seeds, 'prefix', redis.sha1hex(redis.call('HGET', seeds, 'prefix') .. cjson.decode(ARGV[12])[2]))
    end
    redis.call('HSET', seeds, ARGV[11], ARGV[12], 'id:' .. request_id, ARGV[11],
        'count', tonumber(ARGV[11]) + 1)
end
return 1
