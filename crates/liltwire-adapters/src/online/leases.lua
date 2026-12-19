-- All keys are explicit and share a cluster slot. Expiry scores use Redis time.
-- The user ID and owner (JSON tuple of UUID, gateway and identity) stay opaque
-- strings to preserve all 64 bits across the Lua and cjson boundaries.
local records, expiry, realm, user = unpack(KEYS)
local op, id, owner = unpack(ARGV)
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
local function deadline(key, sid)
    return tonumber(redis.call('ZSCORE', key, sid)) or 0
end
local function read(sid)
    return cjson.decode(redis.call('HGET', records, sid))
end
if op == 'session' then
    local stop = deadline(expiry, id)
    if stop <= now then return {} end
    return {{read(id).owner, stop}}
end

if op == 'user' or op == 'group' or op == 'stats' then
    local results, seen, count = {}, {}, 0
    local ids = redis.call('ZRANGEBYSCORE', user or realm, now + 1, '+inf')
    for _, sid in ipairs(ids) do
        local record = read(sid)
        if op == 'stats' then
            if not seen[record.user] then
                seen[record.user] = true
                count = count + 1
            end
        elseif op == 'user' or record.groups[id] then
            table.insert(results, {record.owner, deadline(expiry, sid)})
        end
    end
    if op == 'stats' then return {#ids, count} end
    return results
end

local function remove(sid)
    redis.call('HDEL', records, sid)
    for _, key in ipairs({expiry, realm, user}) do redis.call('ZREM', key, sid) end
end
local function extend(ttl)
    local stop = now + tonumber(ttl)
    for _, key in ipairs({expiry, realm, user}) do
        redis.call('ZADD', key, stop, id)
        local last = redis.call('ZREVRANGE', key, 0, 0, 'WITHSCORES')[2]
        redis.call('PEXPIREAT', key, last)
        if key == expiry then redis.call('PEXPIREAT', records, last) end
    end
    return stop
end

local stop = deadline(expiry, id)
if op == 'acquire' then
    local uid, ttl, mode, cap = ARGV[4], ARGV[5], ARGV[6], tonumber(ARGV[7])
    local account, generation = ARGV[8], ARGV[9]
    if stop > now then return {'collision', 0, {}} end
    -- Expired members of inactive indexes are reclaimed by the index's own TTL.
    redis.call('ZREMRANGEBYSCORE', realm, '-inf', now)
    redis.call('ZREMRANGEBYSCORE', user, '-inf', now)
    local current = redis.call('ZCARD', user)
    if mode == 'reject' and current > 0 then return {'duplicate', 0, {}} end
    local needed = redis.call('ZCARD', realm) + 1
    if mode == 'kick' then needed = needed - current end
    if cap > 0 and needed > cap then
        return {'full', redis.call('ZRANGE', realm, 0, 0, 'WITHSCORES')[2] - now, {}}
    end
    local displaced = {}
    local old = {}
    if mode == 'kick' then
        old = redis.call('ZRANGE', user, 0, -1)
        for _, sid in ipairs(old) do
            local record = read(sid)
            -- Generation is padded to 20 digits, so comparison preserves u64.
            if record.account ~= account or record.generation > generation then
                return {'duplicate', 0, {}}
            end
            table.insert(displaced, {record.owner, deadline(expiry, sid)})
        end
    end
    for _, sid in ipairs(old) do remove(sid) end
    -- Bounded cleanup outpaces new records even during sustained churn.
    for _, sid in ipairs(redis.call('ZRANGEBYSCORE', expiry, '-inf', now, 'LIMIT', 0, 64)) do
        redis.call('HDEL', records, sid)
        redis.call('ZREM', expiry, sid)
    end
    redis.call('HSET', records, id, cjson.encode({
        owner=owner, user=uid, account=account, generation=generation, groups={}
    }))
    return {'ok', extend(ttl), displaced}
end

if stop <= now or stop ~= tonumber(ARGV[4]) then return 0 end
local record = read(id)
if record.owner ~= owner then return 0 end
if op == 'unregister' then remove(id); return 1 end
if op == 'renew' then return extend(ARGV[5]) end
local group = ARGV[5]
if op == 'track' then
    if record.groups[group] then return 1 end
    local count = 0
    for _ in pairs(record.groups) do count = count + 1 end
    if count >= tonumber(ARGV[6]) then return -1 end
    record.groups[group] = true
elseif op == 'untrack' then
    record.groups[group] = nil
else
    return redis.error_reply('unknown online operation')
end
redis.call('HSET', records, id, cjson.encode(record))
return 1
