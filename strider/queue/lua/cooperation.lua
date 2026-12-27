-- 同库在实际发布、领取、确认和封存点复核同一控制身份。
local function active_cooperation_member(key, member, proof, now)
    local raw = redis.call('GET', key)
    if not raw then return false end
    local rec = cjson.decode(raw)
    if rec.run_id ~= member[1] or rec.cooperation_attempt ~= member[2]
        or rec.request_digest ~= member[3] or rec.owner_epoch ~= member[4]
        or rec.host_id ~= member[5] or rec.supervisor_id ~= member[6]
        or rec.execution_ref ~= member[7] or rec.cooperation_control_source ~= member[8]
        or rec.seed_generation ~= proof.generation
        or rec.seed_dataset ~= proof.dataset or rec.status ~= 'running'
        or rec.activation_stage ~= 'activated' or rec.terminal_receipt ~= cjson.null
        or rec.termination_fenced_epoch >= rec.owner_epoch or rec.exit_proof_json
        or rec.termination_unverified or rec.launch_pending
        or (tonumber(rec.owner_lease_expires_at) or 0) <= now then return false end
    return true
end

-- 到齐、入队和正常耗尽共用同一个判据。独立控制库只在已核实的租约期内有效。
local function cooperation_ready(group, seeds, proof, first_control)
    local t = redis.call('TIME')
    local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
    if redis.call('HGET', group, 'identity') ~= proof.identity
        or redis.call('HGET', group, 'state') ~= 'open'
        or redis.call('HGET', group, 'generation') ~= proof.generation
        or redis.call('HGET', group, 'dataset') ~= proof.dataset
        or redis.call('HGET', seeds, 'generation') ~= proof.generation
        or redis.call('HGET', seeds, 'dataset') ~= proof.dataset then return false end
    local pending = false
    if proof.proposal ~= '' and (proof.deadline <= now
        or redis.call('HGET', group, 'proposal') ~= proof.proposal) then return false end
    for i, slot in ipairs(proof.slots) do
        if redis.call('HGET', group, 'member:' .. i) ~= slot
            or (tonumber(redis.call('HGET', group, 'until:' .. i)) or 0) <= now then return false end
        local key, member = unpack(cjson.decode(slot))
        if key == '' and i > 1 and proof.proposal ~= ''
            and redis.call('HGET', group, 'seen:' .. i) ~= proof.proposal then pending = true end
        if key ~= '' then
            if KEYS[first_control] ~= key then return false end
            first_control = first_control + 1
            if not active_cooperation_member(key, member, proof, now) then return false end
        end
    end
    if pending then return nil end
    return true
end
