-- Release Read Lock
-- KEYS[1]   lock key
-- ARGV[1]   client id
-- return number of remaining locks, nil if not a reader

local lockKey = KEYS[1]
local clientId = ARGV[1]

if redis.call('hexists', lockKey, clientId) == 0 then
    return nil
end

local reentry = tonumber(redis.call('hincrby', lockKey, clientId, -1))

if reentry > 0 then
    return redis.call('hlen', lockKey)
else
    redis.call('hdel', lockKey, clientId)
    local remaining = redis.call('hlen', lockKey)
    if remaining == 0 then
        redis.call('del', lockKey)
        -- In a more advanced version, we could publish a message here to unpark writers
    end
    return remaining
end
