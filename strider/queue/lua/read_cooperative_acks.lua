-- 每页最多复核 128 个已封存的结果。外层 WATCH 保证页间没有改写或淘汰。
local group, header, refs, seeds, outcomes = unpack(KEYS)
local h = ack_header(group, header, refs, seeds)
if not h then return {'ack_evidence_incomplete'} end
if h.seal == '' then return {'ack_unsealed'} end
if (ARGV[2] == '' and (redis_primary() ~= h.source or ARGV[1] ~= process)) or (ARGV[2] ~= '' and h.seal ~= ARGV[2]) then
    return {'ack_continuity_missing'}
end
if h.seal ~= ack_seal(h, group, seeds, outcomes) then return {'ack_seal_mismatch'} end
for i=1,h.size do
    if redis.call('HGET', header, 'seal:' .. i) ~= h.seal then return {'ack_member_missing'} end
end
local n, ref, digest = h.count, h.tail, h.digest
if ARGV[3] ~= '' then
    n, ref, digest = tonumber(ARGV[3]), ARGV[4], ARGV[5]
end
local prefix = #h.runtime .. ':' .. h.runtime .. ':'
for i=1,math.min(128, n) do
    local raw = redis.call('HGET', outcomes, ref)
    if not raw or ack_digest(ref, raw) ~= digest or string.sub(ref, 1, #prefix) ~= prefix
        or redis.call('SISMEMBER', refs, ref) ~= 1 then return {'ack_content_mismatch'} end
    local outcome = cjson.decode(raw)
    local proof = outcome.cooperation
    if outcome.state ~= 'succeeded' or not proof or proof.position ~= n
        or not valid_ack_origin(outcome.lease_token, proof.attempt, proof.fence) then
        return {'ack_origin_missing'}
    end
    local slot = redis.call('HGET', group, 'member:' .. proof.index)
    if not slot or redis.sha1hex(h.generation .. slot) ~= proof.member then return {'ack_member_mismatch'} end
    if proof.seed then
        local seed = redis.call('HGET', seeds, proof.seed)
        if not seed or redis.sha1hex(seed) ~= proof.seed_digest
            or redis.call('HGET', seeds, 'id:' .. cjson.decode(seed)[1]) ~= proof.seed then
            return {'ack_seed_mismatch'}
        end
    end
    ref, digest, n = proof.previous, proof.digest, n-1
end
if n == 0 and (ref ~= '' or digest ~= '') then return {'ack_prefix_mismatch'} end
return {'ok', h.count, h.runtime, h.generation, h.seal, n, ref, digest}
