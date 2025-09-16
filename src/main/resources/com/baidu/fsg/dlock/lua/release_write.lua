-- Release Write Lock
-- KEYS[1]   lock key
-- ARGV[1]   client id
-- return reentry count if still held, 0 if released, nil if not owner

local lockKey = KEYS[1]
local clientId = ARGV[1]

local writer = redis.call('hget', lockKey, 'writer')
if not writer or writer ~= clientId then
    return nil
end

local reentry = tonumber(redis.call('hincrby', lockKey, 'reentry', -1))

if reentry > 0 then
    -- Still held
    return reentry
else
    -- Released
    redis.call('del', lockKey)
    -- In a more advanced version, we could publish a message here to unpark waiters
    return 0
end
