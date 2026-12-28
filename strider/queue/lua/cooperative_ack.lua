-- 与 F04 的组头和投种头同槽。集合只保存已有运行结果引用，来源沿用 run_results。
local function ack_server()
    return string.match(redis.call('INFO', 'server'), 'run_id:([%w]+)')
end

local function ack_header(group, header, refs, seeds)
    local generation, dataset, identity, state, arrivals = unpack(redis.call('HMGET', group,
        'generation', 'dataset', 'identity', 'state', 'arrivals'))
    local gen, ds, frozen, runtime, size, total, source, count, tail, digest, seal = unpack(
        redis.call('HMGET', header, 'generation', 'dataset', 'identity', 'runtime', 'size', 'total',
                   'source', 'count', 'tail', 'digest', 'seal'))
    local n = tonumber(count)
    local roots = tonumber(redis.call('HGET', header, 'roots'))
    if not generation or generation ~= gen or not dataset or dataset ~= ds or not identity or identity ~= frozen
        or not runtime or not source or not tail or not digest or not seal or not total
        or not tonumber(size) or tonumber(size) < 2 or size ~= arrivals or not roots
        or redis.call('HLEN', group) ~= 6 + 3 * tonumber(size)
        or (state ~= 'open' and state ~= 'seeded') or not n
        or redis.call('HGET', seeds, 'generation') ~= gen or redis.call('HGET', seeds, 'dataset') ~= ds
        or redis.call('HEXISTS', header, 'pending') == 1 or redis.call('SCARD', refs) ~= n
        or redis.call('PTTL', group) ~= -1 or redis.call('PTTL', header) ~= -1
        or redis.call('PTTL', seeds) ~= -1 or (n > 0 and redis.call('PTTL', refs) ~= -1) then return nil end
    return {generation=gen, dataset=ds, identity=frozen, runtime=runtime, size=tonumber(size),
            total=total, source=source, count=n, roots=roots, tail=tail, digest=digest, seal=seal, state=state}
end

-- 未绑定的普通队列不能替协作成员领取或确认。异库每次查权，只兑现本次未过期授权。
local function ack_member(first, grant, now)
    local group, header, refs, seeds = KEYS[first], KEYS[first+1], KEYS[first+2], KEYS[first+3]
    if not grant or grant == '' then
        if redis.call('EXISTS', group, header, refs) ~= 0 then return false end
        return nil
    end
    local proof = cjson.decode(grant)
    local h = ack_header(group, header, refs, seeds)
    if not h or h.source ~= ack_server() or proof.deadline <= now
        or h.identity ~= proof.identity or h.generation ~= proof.generation or h.dataset ~= proof.dataset
        or redis.call('HGET', group, 'member:' .. proof.index) ~= proof.slot then return false end
    local key, member = unpack(cjson.decode(proof.slot))
    if key ~= '' and (KEYS[first+4] ~= key or not active_cooperation_member(key, member, proof, now)) then
        return false
    end
    h.index = proof.index
    h.member = redis.sha1hex(h.generation .. proof.slot)
    return h
end

-- 将本次尝试的不可变字段和实际领取正文固定在元数据中，续租仅改变截止时间。
local function ack_claim(lease, payload)
    return redis.sha1hex(cjson.encode({lease.generation, lease.cooperation, lease.lease_token,
        lease.attempt, lease.fencing_token, payload}))
end

local function valid_ack_origin(token, attempt, fence)
    return type(token) == 'string' and token ~= ''
        and type(attempt) == 'number' and attempt > 0 and attempt == math.floor(attempt)
        and type(fence) == 'number' and fence > 0 and fence == math.floor(fence)
end

local function ack_digest(ref, raw)
    return redis.sha1hex(#ref .. ':' .. ref .. raw)
end

-- 封存值限定运行、代次、完整成员执行身份及全部成功明细。空集合也需要各成员确认。
local function ack_seal(h, group, seeds, outcomes)
    if h.state ~= 'seeded' or h.roots ~= tonumber(h.total) or h.count < h.roots
        or redis.call('HGET', seeds, 'count') ~= h.total
        or redis.call('HLEN', seeds) ~= 3 + 2 * tonumber(h.total)
        or redis.call('HLEN', outcomes) ~= h.count
        or (h.count > 0 and redis.call('PTTL', outcomes) ~= -1) then return nil end
    local data = {group, h.identity, h.generation, h.dataset, h.runtime, h.total, h.source,
                  tostring(h.count), h.tail, h.digest}
    for i=1,h.size do
        local slot = redis.call('HGET', group, 'member:' .. i)
        if not slot then return nil end
        data[#data+1] = slot
    end
    return redis.sha1hex(cjson.encode(data))
end
