-- Acquire Write Lock
-- KEYS[1]   lock key
-- ARGV[1]   client id
-- ARGV[2]   lease time in milliseconds
-- return 1 for new lock, >1 for reentrant lock, 0 for failure

local lockKey = KEYS[1]
local clientId = ARGV[1]
local leaseTime = ARGV[2]

local writer = redis.call('hget', lockKey, 'writer')

-- Handle reentrant write lock
if writer and writer == clientId then
    local reentry = redis.call('hincrby', lockKey, 'reentry', 1)
    redis.call('pexpire', lockKey, leaseTime)
    return reentry
end

-- Fail if lock is held by another writer or any readers
if redis.call('hlen', lockKey) > 0 then
    return 0
end

-- Acquire new lock
redis.call('hset', lockKey, 'writer', clientId)
redis.call('hset', lockKey, 'reentry', 1)
redis.call('pexpire', lockKey, leaseTime)
return 1
