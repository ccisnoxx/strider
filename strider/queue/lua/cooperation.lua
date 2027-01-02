-- 独立恢复运行在业务库只保留当前执行身份，不保存激活令牌。原主不能撤销后继。
local function recovery_authorized(seeds, owner, control, running, stopping, counts, stamp, now, grant)
    if not owner_current(seeds, owner, stamp)
        or redis.call('PTTL', seeds) ~= -1 then return false end
    local identity = cjson.decode(stamp)
    local generation, dataset, run, epoch = unpack(identity)
    local gen, ds, n, prefix = unpack(redis.call('HMGET', seeds, 'generation', 'dataset', 'count', 'prefix'))
    local count = tonumber(n)
    if gen ~= generation or ds ~= dataset or not count or not prefix
        or redis.call('HLEN', seeds) ~= 5 + redis.call('HEXISTS', seeds, 'witness_cursor') + 2 * count then return false end
    -- 执行身份第七项为见证激活序号。只有本次队列调用可以消费这一对游标。
    if identity[7] then
        local write = grant and grant.write
        if not write or write[1] ~= (redis.call('HGET', seeds, 'witness_cursor') or '')
            or type(write[2]) ~= 'string' or #write[2] ~= 32 or write[2] == write[1] then return false end
        -- 同库必须仍是本次预留的历史位置。失权时连业务游标也不能推进。
        if control ~= seeds and (type(write[3]) ~= 'string' or #write[3] ~= 40
            or redis.call('HGET', counts, 'history:' .. generation) ~= write[3]) then return false end
        redis.call('HSET', seeds, 'witness_cursor', write[2])
    end
    -- 正常投种可以在领取查权和实际写入之间继续推进，不能低于查权时已确认的下界。
    if grant and not grant.seed and (not grant.verified or count < grant.verified
        or (count == grant.verified and prefix ~= grant.prefix)) then return false end
    if control == seeds then return true end
    local raw = redis.call('GET', control)
    if not raw then return false end
    local rec = cjson.decode(raw)
    return running_indexes(running, stopping, run) and latest_recovery(counts, rec)
        and rec.run_id == run and rec.owner_epoch == epoch and active_execution(rec, now)
        and rec.seed_generation == generation and rec.seed_dataset == dataset
        and matches_prefix(count, prefix, rec.seed_verified, rec.seed_prefix, rec.seed_intent)
        and type(rec.seed_binding) == 'table' and rec.seed_binding[1] == stamp and rec.seed_binding[2] == ''
end

-- 同库在实际发布、领取、确认和封存点复核同一控制身份。
local function active_cooperation_member(key, running, stopping, member, proof, now)
    local raw = redis.call('GET', key)
    if not raw then return false end
    local rec = cjson.decode(raw)
    if not running_indexes(running, stopping, member[1])
        or rec.run_id ~= member[1] or rec.cooperation_attempt ~= member[2]
        or rec.request_digest ~= member[3] or rec.owner_epoch ~= member[4]
        or rec.host_id ~= member[5] or rec.supervisor_id ~= member[6]
        or rec.execution_ref ~= member[7] or rec.cooperation_control_source ~= member[8]
        or rec.seed_generation ~= proof.generation
        or rec.seed_dataset ~= proof.dataset or not active_execution(rec, now) then return false end
    return true
end

-- 同库进程重启仅保留已有 F04 前缀重验合同。同一进程发生过主从翻转时禁止继续使用旧授权。
local function cooperation_source(source, remote)
    local primary = redis_primary()
    local prior_process = string.match(source, '^([^:]+):')
    return primary == source or (not remote and primary and primary ~= ''
        and prior_process and prior_process ~= process)
end

-- 屏障、投种和 ACK 必须观察同一组头。只有准备和收集成员阶段允许名单尚未到齐。
local function ack_header(group, header, refs, seeds, allow_partial)
    local generation, dataset, identity, state, arrivals = unpack(redis.call('HMGET', group,
        'generation', 'dataset', 'identity', 'state', 'arrivals'))
    local gen, ds, frozen, runtime, size, total, source, count, tail, digest, seal = unpack(
        redis.call('HMGET', header, 'generation', 'dataset', 'identity', 'runtime', 'size', 'total',
                   'source', 'count', 'tail', 'digest', 'seal'))
    local n = tonumber(count)
    local roots = tonumber(redis.call('HGET', header, 'roots'))
    local members, arrived = tonumber(size), tonumber(arrivals)
    local positions, expected = tonumber(redis.call('HGET', seeds, 'count')), tonumber(total)
    if not generation or generation == '' or generation ~= gen or not dataset or dataset == '' or dataset ~= ds
        or not identity or identity ~= frozen or not runtime or runtime == '' or not source or source == ''
        or not tail or not digest or not seal or not n or n < 0 or not roots or roots < 0 or roots > n
        or not members or members < 2 or not arrived or arrived < 0 or arrived > members
        or not positions or not expected or positions < 0 or positions > expected or roots > positions
        or (not allow_partial and arrivals ~= size)
        or (state ~= 'open' and state ~= 'seeded' and not (allow_partial and state == 'aborted'))
        or (state == 'seeded' and (positions ~= expected or arrivals ~= size))
        or (seal ~= '' and state ~= 'seeded')
        or (seal == '' and redis.call('HLEN', header) ~= 12)
        or redis.call('HLEN', group) ~= 6 + 3 * arrived
        or redis.call('HEXISTS', group, 'proposal') == 0
        or redis.call('HLEN', seeds) ~= 3 + 2 * positions
        or redis.call('HGET', seeds, 'generation') ~= gen or redis.call('HGET', seeds, 'dataset') ~= ds
        or redis.call('HEXISTS', header, 'pending') == 1 or redis.call('SCARD', refs) ~= n
        or redis.call('PTTL', group) ~= -1 or redis.call('PTTL', header) ~= -1
        or redis.call('PTTL', seeds) ~= -1 or (n > 0 and redis.call('PTTL', refs) ~= -1) then return nil end
    return {generation=gen, dataset=ds, identity=frozen, runtime=runtime, size=members, arrivals=arrived,
            total=total, source=source, count=n, roots=roots, tail=tail, digest=digest, seal=seal, state=state}
end

-- 到齐、入队和正常耗尽共用同一个判据。独立控制库只在已核实的租约期内有效。
local function cooperation_ready(group, seeds, proof, first_control, consumer)
    local t = redis.call('TIME')
    local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
    local h = ack_header(group, KEYS[first_control-2], KEYS[first_control-1], seeds)
    if not h or h.identity ~= proof.identity or h.generation ~= proof.generation or h.dataset ~= proof.dataset
        or h.size ~= #proof.slots or h.total ~= tostring(proof.total)
        or (h.state ~= 'open' and not consumer) then return false end
    local pending, remote = false, false
    if proof.deadline > 0 and proof.deadline <= now then return false end
    if proof.proposal ~= '' and redis.call('HGET', group, 'proposal') ~= proof.proposal then return false end
    for i, slot in ipairs(proof.slots) do
        if redis.call('HGET', group, 'member:' .. i) ~= slot
            or redis.call('HEXISTS', group, 'seen:' .. i) == 0 then return false end
        if h.state == 'open' and (tonumber(redis.call('HGET', group, 'until:' .. i)) or 0) <= now then
            return false
        end
        local key, member = unpack(cjson.decode(slot))
        if key == '' then remote = true end
        if key == '' and i > 1 and proof.proposal ~= ''
            and redis.call('HGET', group, 'seen:' .. i) ~= proof.proposal then pending = true end
        if key ~= '' then
            if KEYS[first_control] ~= key then return false end
            if h.state == 'open' and not active_cooperation_member(
                key, KEYS[first_control+1], KEYS[first_control+2], member, proof, now) then
                return false
            end
            first_control = first_control + 3
        end
    end
    if not cooperation_source(h.source, remote) then return false end
    if pending then return nil end
    return true
end
