-- Acquire Read Lock
-- KEYS[1]   lock key
-- ARGV[1]   client id
-- ARGV[2]   lease time in milliseconds
-- return reentry count on success, 0 on failure

local lockKey = KEYS[1]
local clientId = ARGV[1]
local leaseTime = ARGV[2]

local writer = redis.call('hget', lockKey, 'writer')
if writer then
    return 0 -- Write lock is held, cannot acquire read lock
end

-- Acquire or re-enter read lock
local reentry = redis.call('hincrby', lockKey, clientId, 1)

-- If this is the first read lock, the key might not have an expiry
if reentry == 1 and redis.call('hlen', lockKey) == 1 then
    redis.call('pexpire', lockKey, leaseTime)
else
    -- Refresh lease for all lock holders
    redis.call('pexpire', lockKey, leaseTime)
end

return reentry
