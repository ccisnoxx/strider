-- 未绑定的普通队列不能替协作成员领取或确认。异库每次查权，只兑现本次未过期授权。
-- 顺序由 RedisLeaseQueue._membership_keys 定义。租约操作共用后缀，封存从首键开始。
local membership_width = 9
local function ack_member(first, grant, now)
    local group, header, refs, seeds = KEYS[first], KEYS[first+1], KEYS[first+2], KEYS[first+3]
    if not grant or grant == '' then
        if redis.call('EXISTS', group, header, refs, seeds, KEYS[first+5]) ~= 0 then return false end
        return nil
    end
    local proof = cjson.decode(grant)
    if proof.deadline <= now then return false end
    if proof.owner then
        if redis.call('EXISTS', group, header, refs) ~= 0
            or not recovery_authorized(seeds, KEYS[first+5], KEYS[first+4],
                KEYS[first+6], KEYS[first+7], KEYS[first+8], proof.owner, now, proof) then return false end
        return nil, proof.owner
    end
    local h = ack_header(group, header, refs, seeds)
    if not h or h.source ~= redis_primary()
        or h.identity ~= proof.identity or h.generation ~= proof.generation or h.dataset ~= proof.dataset
        or (h.state == 'open' and (tonumber(redis.call('HGET', group, 'until:' .. proof.index)) or 0) <= now)
        or redis.call('HGET', group, 'member:' .. proof.index) ~= proof.slot then return false end
    local key, member = unpack(cjson.decode(proof.slot))
    if key ~= '' and (KEYS[first+4] ~= key or not active_cooperation_member(key, KEYS[first+6], KEYS[first+7], member, proof, now)) then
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
