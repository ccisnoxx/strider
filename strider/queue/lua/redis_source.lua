-- 绑定与 STOP 按客户端固定的逻辑库核对地址。运行时逐条比较完整绑定和本节点主库身份。
local function business_source(database)
    local id = redis_primary()
    return id and id .. database
end

local function owner_current(seeds, key, stamp)
    if redis.call('GET', key) ~= stamp or redis.call('PTTL', key) ~= -1
        or redis.call('HGET', seeds, 'binding') ~= stamp then return false end
    local source = cjson.decode(stamp)[5]
    return type(source) == 'string' and string.gsub(source, '/[1-9]%d*$', '') == redis_primary()
end

-- 只允许精确的已证前缀，或唯一已授权但未确认的下一项。换代与投种使用相同判据。
local function matches_prefix(count, digest, verified, prefix, intent)
    if type(prefix) ~= 'string' then return false end
    if count == verified then return digest == prefix end
    return type(intent) == 'string' and intent ~= '' and count == verified + 1
        and digest == redis.sha1hex(prefix .. intent)
end

-- 每条独立恢复链仅保留一个校验值。运行键单独回退不能复活旧进度、撤销前资格或前序分支。
-- 排除心跳和租约等监督状态，避免保活竞争改写业务证据。
local function recovery_tip(rec)
    local receipt = rec.terminal_receipt
    local result = type(receipt) == 'table' and {receipt.owner_epoch, receipt.status, receipt.exit_code} or false
    return redis.sha1hex(cjson.encode({
        rec.run_id, rec.recovery_checkpoint or '', rec.seed_binding, rec.seed_dataset, rec.seed_prefix,
        rec.seed_verified, rec.seed_cursor, rec.seed_complete, rec.seed_intent, rec.seed_revoked or false,
        result, rec.exit_proof_json or '', rec.witness_revision
    }))
end

local function latest_recovery(key, rec, permit)
    if not rec.run_context then return true end
    return type(rec.seed_generation) == 'string' and redis.call('PTTL', key) == -1
        and redis.call('HGET', key, 'latest:' .. rec.seed_generation) == recovery_tip(rec) .. (permit and ':' .. permit or '')
end

-- 旧运行记录和运行索引可能一起回退。停止索引仍在时不得恢复执行资格。
local function running_indexes(running, stopping, id)
    return redis.call('SISMEMBER', running, id) == 1 and redis.call('SISMEMBER', stopping, id) == 0
end

-- 只用于已激活的业务操作。启动、撤销和退出证明各有自己的状态条件。
local function active_execution(rec, now)
    return rec.status == 'running' and not rec.seed_revoked and rec.activation_stage == 'activated'
        and not rec.launch_pending and not rec.termination_unverified
        and rec.terminal_receipt == cjson.null and not rec.exit_proof_json
        and rec.termination_fenced_epoch < rec.owner_epoch and (tonumber(rec.owner_lease_expires_at) or 0) > now
end
