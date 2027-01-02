local primary, process
local function redis_primary()
    if primary then return primary end
    local server = redis.pcall('INFO', 'server')
    if type(server) ~= 'string' then return '' end
    process = string.match(server, 'run_id:([%w]+)')
    local info = redis.pcall('INFO', 'replication')
    if not process or type(info) ~= 'string' or not string.find(info, 'role:master', 1, true) then return nil end
    local replid = string.match(info, 'master_replid:([%w]+)')
    if not replid then return nil end
    primary = process .. ':' .. replid
    return primary
end
