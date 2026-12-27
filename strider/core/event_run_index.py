"""Redis Outbox 的运行索引。管理端保留全局库存，运行端只访问自己的事件。

同一个同槽 ZSET 的所有分值均为零。按运行和状态作字典序范围查询，
时间使用固定宽度的非负 Redis 秒数，保留原库存的时间、事件 ID 顺序。
索引成员还包括请求和活跃事件类型，避免按运行排空时遍历历史。
"""

RUN_INDEX_LUA = """
local run_index = KEYS[#KEYS]
local scope = table.remove(ARGV)
if scope ~= '' and not redis.call('ZSCORE', run_index, '!checked-v2') then
    return redis.error_reply('Outbox run index is not verified')
end

local function prefix(run, category, value)
    return #run .. ':' .. run .. category .. #value .. ':' .. value .. ':'
end

local function rank(score)
    return string.format('%024.9f', score)
end

local function owned(meta)
    return scope == '' or meta.run_id == scope
end

-- rank 取自原始分值，不能从 cjson 截断精度后的时间反推待删除的成员。
local function update_index(eid, meta, score)
    local run = meta.run_id
    if type(run) ~= 'string' then return end
    -- 空归属保留在不可绑定的空前缀中。每条事件都有状态、请求两项，
    -- 活跃时再有一项类型索引，诊断可用全局库存核对覆盖数量。
    if meta.run_rank then redis.call('ZREM', run_index, meta.run_rank .. eid) end
    if score then
        meta.run_rank = prefix(run, 's', meta.status) .. rank(score)
        redis.call('ZADD', run_index, 0, meta.run_rank .. eid)
    end
    local request = prefix(run, 'r', meta.request_id or '') .. eid
    if score then redis.call('ZADD', run_index, 0, request)
    else redis.call('ZREM', run_index, request) end
    local key = prefix(run, 't', meta.event_type) .. eid
    if score and (meta.status == 'pending' or meta.status == 'leased') then
        redis.call('ZADD', run_index, 0, key)
    else
        redis.call('ZREM', run_index, key)
    end
end

local function save_meta(key, eid, meta, score)
    update_index(eid, meta, score)
    local raw = cjson.encode(meta)
    redis.call('HSET', key, eid, raw)
    return raw
end

local function candidates(key, meta_key, state, cutoff, limit)
    if scope == '' then
        return redis.call('ZRANGEBYSCORE', key, '-inf', cutoff, 'LIMIT', 0, limit)
    end
    local p = prefix(scope, 's', state)
    local rows = redis.call('ZRANGEBYLEX', run_index, '[' .. p,
        '[' .. p .. rank(cutoff) .. string.char(255), 'LIMIT', 0, limit)
    for i, row in ipairs(rows) do
        local eid = string.sub(row, #p + 25)
        local raw = redis.call('HGET', meta_key, eid)
        local meta = raw and cjson.decode(raw)
        local score = redis.call('ZSCORE', key, eid)
        if not meta or not owned(meta) or meta.status ~= state or not score
            or row ~= p .. rank(tonumber(score)) .. eid then
            error('Stale Outbox run index, rebuild offline')
        end
        rows[i] = eid
    end
    return rows
end
"""

# 老版本的 !ready 只确认了元数据扫描。新扫描开始时清除旧派生项，
# 并发接管者共用构建中的索引，不能清空另一位接管者已经复核的页。
INDEX_BUILD_LUA = """
local index = KEYS[1]
if ARGV[1] == 'publish' then
    -- 另一轮显式 reset 已清空本轮扫描过的页。禁止旧扫描代为签发标记。
    if not redis.call('ZSCORE', index, ARGV[2]) then
        return redis.error_reply('Outbox run index reset during rebuild')
    end
    redis.call('ZADD', index, 0, '!ready', 0, '!checked-v2', 0, '!inventory-v1')
    return 1
end
if ARGV[1] == 'open' then
    local checked = redis.call('ZSCORE', index, '!checked-v2')
    local ready = redis.call('ZSCORE', index, '!ready')
    if checked and ready then return false end
    if not checked and not ready then
        local active = redis.call('ZRANGEBYLEX', index, '[!build:', '[!build:' .. string.char(255), 'LIMIT', 0, 1)
        if active[1] then return active[1] end
    end
end
redis.call('DEL', index)
local build = '!build:' .. ARGV[2]
redis.call('ZADD', index, 0, build)
return build
"""

INVENTORY_LUA = """
local function consistent(eid, status, meta, event)
    return type(meta) == 'table' and type(event) == 'table'
        and meta.status == status and event.event_id == eid
        and type(event.event_type) == 'string' and type(event.run_id) == 'string'
        and type(event.request_id) == 'string'
        and (meta.run_id == nil or meta.run_id == event.run_id)
        and (meta.request_id == nil or meta.request_id == event.request_id)
        and (meta.event_type == nil or meta.event_type == event.event_type)
end
"""

# 分页只提供候选 ID。以当前脚本内的正文、元数据和四份库存为准。
# 页间已经被合法清理的 ID 可以消失，同 ID 新事件必须按新的实际状态建立索引。
BACKFILL_LUA = RUN_INDEX_LUA + INVENTORY_LUA + """
local inventory = {pending=KEYS[3], leased=KEYS[4], succeeded=KEYS[5], dead=KEYS[6]}
local function fail(eid, reason)
    return redis.error_reply('Outbox inventory ' .. reason .. ' for event ' .. eid)
end
for _, eid in ipairs(ARGV) do
    local raw = redis.call('HGET', KEYS[1], eid)
    local body = redis.call('HGET', KEYS[2], eid)
    local status, score
    for name, key in pairs(inventory) do
        local value = redis.call('ZSCORE', key, eid)
        if value then
            if status then return fail(eid, 'has conflicting states') end
            status, score = name, tonumber(value)
        end
    end
    if raw or body or status then
        if not raw or not body or not status then
            return fail(eid, 'is missing event data, metadata or status')
        end
        local ok_meta, meta = pcall(cjson.decode, raw)
        local ok_body, event = pcall(cjson.decode, body)
        if not ok_meta or not ok_body or not consistent(eid, status, meta, event) then
            return fail(eid, 'has inconsistent identity, owner or status')
        end
        if type(event.idempotency_key) ~= 'string'
            or redis.call('HGET', KEYS[7], event.idempotency_key) ~= eid
            or type(meta.aliases or {}) ~= 'table' then
            return fail(eid, 'is missing an idempotency mapping')
        end
        for key, linked in pairs(meta.aliases or {}) do
            if linked ~= true or redis.call('HGET', KEYS[7], key) ~= eid then
                return fail(eid, 'has a conflicting alias')
            end
        end
        meta.run_id = event.run_id
        meta.event_type = event.event_type
        meta.request_id = event.request_id
        -- 冷启动只信任原始状态集合的分值。旧 run_rank 不能删除其他事件的成员。
        meta.run_rank = nil
        save_meta(KEYS[1], eid, meta, score)
    end
end
return 1
"""

# 元数据页已核对每个事件的全部库存。反向扫描只查仍然存在的孤立记录，
# 避免按正文、状态再解码和写入同一事件两次。新登记与删除均在同槽脚本内完成。
VERIFY_MEMBERS_LUA = """
local source = table.remove(ARGV)
for _, eid in ipairs(ARGV) do
    if redis.call('HEXISTS', KEYS[1], eid) == 0 then
        local present
        if source == 'body' then
            present = redis.call('HEXISTS', KEYS[2], eid) == 1
        else
            present = redis.call('ZSCORE', KEYS[2], eid)
        end
        if present then return redis.error_reply('Outbox inventory missing metadata for event ' .. eid) end
    end
end
return 1
"""

# 从正向映射的另一端核验。只指向同一个 ID，无法证明旧别名属于当前正文。
VERIFY_ALIASES_LUA = """
for _, key in ipairs(ARGV) do
    local eid = redis.call('HGET', KEYS[1], key)
    if eid then
        local body = redis.call('HGET', KEYS[2], eid)
        local raw = redis.call('HGET', KEYS[3], eid)
        local event = body and cjson.decode(body)
        local meta = raw and cjson.decode(raw)
        if not event or not meta or event.event_id ~= eid or
            (event.idempotency_key ~= key and not (meta.aliases and meta.aliases[key] == true)) then
            return redis.error_reply('Outbox unverified idempotency alias for event ' .. eid)
        end
    end
end
return 1
"""

DUE_COUNT_LUA = RUN_INDEX_LUA + """
local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
if scope == '' then return redis.call('ZCOUNT', KEYS[1], '-inf', now) end
local p = prefix(scope, 's', 'pending')
return redis.call('ZLEXCOUNT', run_index, '[' .. p, '[' .. p .. rank(now) .. string.char(255))
"""


# 恢复状态事件时在同一个快照内取出索引页和正文。游标按成员续读，
# 页间清理不会使后续条目因排名前移而被跳过。
TASK_STATE_PAGE_LUA = """
if not redis.call('ZSCORE', KEYS[1], '!checked-v2') then
    return redis.error_reply('Outbox run index is not verified')
end
local rows = redis.call('ZRANGEBYLEX', KEYS[1], ARGV[1], ARGV[2], 'LIMIT', 0, 128)
if #rows == 0 then return {} end
local result = {rows[#rows]}
for _, row in ipairs(rows) do
    local eid = string.sub(row, tonumber(ARGV[3]) + 1)
    local raw = redis.call('HGET', KEYS[2], eid)
    local meta = raw and cjson.decode(raw)
    if not meta or meta.run_id ~= ARGV[4] or (meta.status ~= 'pending' and meta.status ~= 'leased') then
        return redis.error_reply('Stale Outbox task state index, rebuild offline')
    end
    table.insert(result, {eid, redis.call('HGET', KEYS[3], eid) or ''})
end
return result
"""


def run_prefix(run: str, category: str, value: str) -> bytes:
    owner, name = run.encode(), value.encode()
    return b"%d:%s%s%d:%s:" % (len(owner), owner, category.encode(), len(name), name)
