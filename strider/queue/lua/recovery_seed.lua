-- 恢复重验和同库控制确认均在一个脚本内检查投种头、位置和任务，避免与 ACK 拼接快照。
local function recovery_seed_count(seeds, dataset, generation, owner)
    -- 已绑定的独立执行在确认位置和耗尽时同时核实当前执行身份，授权键在证据键末尾。
    if owner and owner ~= '' and not owner_current(seeds, KEYS[#KEYS], owner) then return nil end
    local gen, ds, n = unpack(redis.call('HMGET', seeds, 'generation', 'dataset', 'count'))
    local count = tonumber(n)
    local width = redis.call('HEXISTS', seeds, 'binding') == 1 and 5 + redis.call('HEXISTS', seeds, 'witness_cursor') or 3
    if not gen or gen == '' or (generation ~= '' and gen ~= generation)
        or not ds or ds == '' or (dataset ~= '' and ds ~= dataset)
        or not count or count < 0 or count ~= math.floor(count)
        or redis.call('PTTL', seeds) ~= -1 or redis.call('HLEN', seeds) ~= width + 2 * count then return nil end
    return count, ds
end

-- 键顺序由 RedisLeaseQueue._seed_evidence_keys 固定。控制提交只查正文是否存在，
-- 恢复重验还需返回传输正文给调用方比对摘要。
local function recovery_seed_at(first, pos, request_id, identity)
    local seeds = KEYS[first]
    local raw = redis.call('HGET', seeds, pos)
    if not raw then return nil end
    local ok, item = pcall(cjson.decode, raw)
    if not ok or type(item) ~= 'table' or type(item[1]) ~= 'string' or item[1] == ''
        or type(item[2]) ~= 'string' or type(item[3]) ~= 'string' or #item ~= 3 then return nil end
    local id = item[1]
    if (identity and (item[2] ~= identity or id ~= request_id))
        or redis.call('HGET', seeds, 'id:' .. id) ~= pos then return nil end
    local payload = redis.call('HEXISTS', KEYS[first+1], id) == 1
    local completed = redis.call('ZSCORE', KEYS[first+2], id)
    local meta = redis.call('HEXISTS', KEYS[first+8], id) == 1
    local active = 0
    for offset = 3, 7 do
        local present = redis.call('ZSCORE', KEYS[first+offset], id) ~= false
        if present then active = active + 1 end
        if offset == 5 and present ~= (redis.call('HEXISTS', KEYS[first+9], id) == 1) then return nil end
        if offset == 7 and present ~= (redis.call('HEXISTS', KEYS[first+10], id) == 1) then return nil end
    end
    if completed and not payload and not meta and active == 0 then return {raw} end
    if not completed and payload and meta and active == 1 then
        if identity then return {raw} end
        return {raw, redis.call('HGET', KEYS[first+1], id)}
    end
    return nil
end
