-- 每名 Worker 在排空后、发出终态回执前确认同一份不可再追加的组证据。
local t = redis.call('TIME')
local h = ack_member(1, ARGV[1], tonumber(t[1]) + tonumber(t[2]) / 1000000)
if not h then return nil end
local outcomes = membership_width + 1
for i=outcomes+1,#KEYS do
    if redis.call('EXISTS', KEYS[i]) ~= 0 then return nil end
end
local seal = ack_seal(h, KEYS[1], KEYS[4], KEYS[outcomes])
if not seal or (h.seal ~= '' and h.seal ~= seal) then return nil end
local field = 'seal:' .. h.index
local previous = redis.call('HGET', KEYS[2], field)
if previous and previous ~= seal then return nil end
redis.call('HSET', KEYS[2], 'seal', seal, field, seal)
return seal
