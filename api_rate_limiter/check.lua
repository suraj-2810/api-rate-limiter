-- Use one server clock and one atomic operation across all policies.
redis.replicate_commands()
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local cost = tonumber(ARGV[1])
local plans, result = {}, {}
local allowed = true

for i, key in ipairs(KEYS) do
    local offset = (i - 1) * 3
    local kind = ARGV[offset + 2]
    local limit = tonumber(ARGV[offset + 3])
    local period = tonumber(ARGV[offset + 4])
    local p = {kind = kind, retry = 0}
    if kind == 'sliding' then
        redis.call('ZREMRANGEBYSCORE', key, '-inf', now - period)
        local count = redis.call('ZCARD', key)
        p.left = limit - count
        if p.left < cost then
            local rank = cost - p.left - 1
            local event = redis.call('ZRANGE', key, rank, rank, 'WITHSCORES')
            p.retry = tonumber(event[2]) + period - now
        end
        p.reset = 0
        if count > 0 then
            local last = redis.call('ZRANGE', key, -1, -1, 'WITHSCORES')
            p.reset = tonumber(last[2]) + period - now
        end
        p.period = period
        p.seq = redis.call('ZCOUNT', key, now, now)
    elseif kind == 'fixed' then
        p.left = limit - tonumber(redis.call('GET', key) or 0)
        p.reset = period - now % period
        if p.left < cost then p.retry = p.reset end
    else
        local fields = redis.call('HMGET', key, 'debt', 'updated')
        local elapsed = math.max(0, now - tonumber(fields[2] or now))
        local debt = math.max(0, tonumber(fields[1] or 0) - elapsed * limit)
        local available = limit * period - debt
        p.left = math.floor(available / period)
        p.retry = math.max(0, math.ceil((cost * period - available) / limit))
        p.reset = math.ceil(debt / limit)
        p.debt = debt + cost * period
        p.limit = limit
    end
    if p.retry > 0 then allowed = false end
    plans[i] = p
end

for i, key in ipairs(KEYS) do
    local p = plans[i]
    if allowed then
        p.left = p.left - cost
        if p.kind == 'sliding' then
            -- Keep requests made in the same millisecond distinct, including weighted costs.
            for unit = 1, cost do
                redis.call('ZADD', key, now, tostring(now) .. ':' .. (p.seq + unit))
            end
            p.reset = p.period
        elseif p.kind == 'fixed' then
            redis.call('INCRBY', key, cost)
        else
            redis.call('HSET', key, 'debt', p.debt, 'updated', now)
            p.reset = math.ceil(p.debt / p.limit)
        end
        redis.call('PEXPIREAT', key, now + p.reset)
    end
    result[i] = {p.left, p.retry, p.reset}
end
return result
