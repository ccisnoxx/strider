-- 领取后的 Worker 操作使用同一组后缀键和一次性授权。无令牌兼容仅限普通队列的可选写入。
-- 返回 false 表示拒绝，nil 表示普通无租约调用，否则返回已核实的当前租约和协作身份。
local first_member = #KEYS - membership_width + 1
local function worker_lease(key, id, token, mode)
    local t = redis.call('TIME')
    local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
    local member, owner = ack_member(first_member, ARGV[#ARGV], now)
    if member == false or (member and member.seal ~= '') then return false end
    if mode == 'optional' and token == '' and not member and not owner then return nil end
    local raw = redis.call('HGET', key, id)
    if not raw then return false end
    local valid, lease = pcall(cjson.decode, raw)
    if not valid or type(lease) ~= 'table' then
        if mode == 'verify' then return false end
        error('Invalid queue lease')
    end
    -- 普通队列的非幂等写入结果不明时，仅在尚未回收且令牌仍匹配时允许暂停重试。
    local expiry = tonumber(redis.call('ZSCORE', KEYS[first_member-1], id))
    local park = mode == 'park' and not owner and not member
    if token == '' or lease.lease_token ~= token or lease.recovery_owner ~= owner
        or lease.cooperation ~= (member and member.member or nil)
        or not expiry or (expiry <= now and not park)
        or ((owner or member) and (type(lease.lease_expires_at) ~= 'number'
            or lease.lease_expires_at <= now or lease.request_id ~= id
            or not valid_ack_origin(token, lease.attempt, lease.fencing_token))) then return false end
    return lease, member, now
end
