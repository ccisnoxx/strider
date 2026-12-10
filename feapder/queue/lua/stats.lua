-- Atomic Queue V2 stats snapshot (Redis Cluster single-slot safe)
-- KEYS[1] = ready
-- KEYS[2] = delayed
-- KEYS[3] = processing
-- KEYS[4] = dead
return {
    redis.call("ZCARD", KEYS[1]),
    redis.call("ZCARD", KEYS[2]),
    redis.call("ZCARD", KEYS[3]),
    redis.call("ZCARD", KEYS[4])
}
