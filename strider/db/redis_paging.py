"""Bounded Redis ZSET pages; returns one lookahead member and its score."""

DUE_PAGE_LUA = """
-- Seek strictly past (score, member), even if the last member was removed
-- or renewed by another client. A score-only cursor skips equal scores.
local key, first = KEYS[1], 0
local now, limit, score, member = ARGV[1], tonumber(ARGV[2]), ARGV[3], ARGV[4]
if score ~= '' then
    if tonumber(redis.call('ZSCORE', key, member)) == tonumber(score) then
        first = redis.call('ZRANK', key, member) + 1
    else
        first = redis.call('ZCOUNT', key, '-inf', '(' .. score)
        local upper = redis.call('ZCOUNT', key, '-inf', score)
        while first < upper do
            local mid = math.floor((first + upper) / 2)
            if redis.call('ZRANGE', key, mid, mid)[1] <= member then
                first = mid + 1
            else
                upper = mid
            end
        end
    end
end
local last = redis.call('ZCOUNT', key, '-inf', now) - 1
if first > last then return {} end
return redis.call('ZRANGE', key, first, math.min(last, first + limit), 'WITHSCORES')
"""
