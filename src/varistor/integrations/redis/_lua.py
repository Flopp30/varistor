"""Lua scripts of the policies on Redis, registered by each storage."""

import typing as t

__all__ = [
    'CACHE_GET',
    'CACHE_SET',
    'CIRCUIT_ACQUIRE',
    'CIRCUIT_ISOLATE',
    'CIRCUIT_PROBED',
    'CIRCUIT_RESET',
    'CIRCUIT_TRIPPED',
    'SCRIPTS',
    'SLIDING_WINDOW',
    'TOKEN_BUCKET',
    'ScriptCall',
]


class ScriptCall(t.NamedTuple):
    """A script with its KEYS and ARGV, ready to run."""

    script: str
    keys: list[str]
    args: list[t.Any]


# Each script runs atomically: no other command runs between its reads and writes.
# A missing key reads as `false` in Lua and comes to Python as None.

# A cache value is stored as `{generation}:{payload}`; `clear()` increments the generation,
# so older values stop matching. KEYS: generation counter, value. Returns the payload or nil.
CACHE_GET = """
-- the stored "{generation}:{payload}"; no key: a miss
local value = redis.call('GET', KEYS[2])
if not value then
    return false
end
-- the current generation, '0' before the first clear(); e.g. head = '3:'
local head = (redis.call('GET', KEYS[1]) or '0') .. ':'
-- written before clear(): drop it now and report a miss
if string.sub(value, 1, #head) ~= head then
    redis.call('DEL', KEYS[2])
    return false
end
-- cut the generation off; Python decodes the rest with the serializer
return string.sub(value, #head + 1)
"""

# KEYS: generation counter, value. ARGV: payload, time to live in milliseconds or ''.
CACHE_SET = """
-- tag the payload with the current generation, read in the same atomic step as the write,
-- so clear() cannot slip in between
local value = (redis.call('GET', KEYS[1]) or '0') .. ':' .. ARGV[1]
if ARGV[2] == '' then
    redis.call('SET', KEYS[2], value)
else
    -- Redis drops the value itself when the time to live passes
    redis.call('SET', KEYS[2], value, 'PX', ARGV[2])
end
"""


# Rate limits run on Redis time: it is one for every process, while the monotonic clocks
# of processes are not comparable.
_NOW = """
-- server time {seconds, microseconds} as one number of seconds
local time = redis.call('TIME')
local now = tonumber(time[1]) + tonumber(time[2]) / 1000000
"""

# The algorithm of `rate.TokenBucket`. KEYS: state hash. ARGV: refill per second (n / per),
# burst, max_wait. Returns the pause before the call may run.
TOKEN_BUCKET = (
    _NOW
    + """
local refill, burst, max_wait = tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3])
-- tokens left and when they were counted; no key: the bucket is full
local state = redis.call('HMGET', KEYS[1], 'tokens', 'updated')
local tokens = burst
if state[1] then
    -- add the tokens refilled since then, up to the bucket size
    tokens = math.min(burst, tonumber(state[1]) + (now - tonumber(state[2])) * refill)
end
-- no whole token: the time until one is refilled
local wait = 0
if tokens < 1 then
    wait = (1 - tokens) / refill
end
-- take the token, possibly ahead of time: below 1, even below 0, is a reservation and
-- the next call waits longer; otherwise take nothing and the pause is the retry_after
if wait <= max_wait then
    tokens = tokens - 1
end
-- '%.17g' keeps the full precision of a double; Lua's default keeps 14 digits
redis.call('HSET', KEYS[1], 'tokens', string.format('%.17g', tokens),
    'updated', string.format('%.17g', now))
-- by then the bucket is full again, which is the same as no key; +1 ms for rounding
redis.call('PEXPIRE', KEYS[1], math.ceil((burst - tokens) / refill * 1000) + 1)
-- a string: Redis would truncate a Lua number reply to an integer
return string.format('%.17g', wait)
"""
)

# The algorithm of `rate.SlidingWindow`. KEYS: sorted set of start times, id counter.
# ARGV: n, per, max_wait. Returns the pause before the call may run.
SLIDING_WINDOW = (
    _NOW
    + """
local n, per, max_wait = tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3])
-- drop the starts that left the window
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', string.format('%.17g', now - per))
-- the window holds n starts, reserved ones included: start when the n-th latest leaves it
local start = now
if redis.call('ZCARD', KEYS[1]) >= n then
    local nth = redis.call('ZRANGE', KEYS[1], -n, -n, 'WITHSCORES')  -- {id, score}
    start = math.max(now, tonumber(nth[2]) + per)
end
-- record the start, possibly in the future; a unique id as the member, or two starts at
-- the same time would merge into one
local wait = start - now
if wait <= max_wait then
    redis.call('ZADD', KEYS[1], string.format('%.17g', start), redis.call('INCR', KEYS[2]))
end
-- both keys live until the latest start leaves the window: then it is empty, the same as
-- no key; +1 ms for rounding
local last = redis.call('ZRANGE', KEYS[1], -1, -1, 'WITHSCORES')
if last[2] then
    local ttl = math.ceil((tonumber(last[2]) + per - now) * 1000) + 1
    redis.call('PEXPIRE', KEYS[1], ttl)
    redis.call('PEXPIRE', KEYS[2], ttl)
end
-- a string: Redis would truncate a Lua number reply to an integer
return string.format('%.17g', wait)
"""
)

# Circuit breaker: Redis keeps the state, each process counts its own window (`LocalCircuits`).
# One hash per breaker; KEYS: the hash, ARGV[1]: time to live in ms (`expiry`). Every call
# renews it, an expired key is a closed circuit; isolated has none. Transitions come back as
# {state, reason}, {'', ''} for none.
_CIRCUIT = """
local key, ttl = KEYS[1], ARGV[1]
local function get(field, default)
    return redis.call('HGET', key, field) or default
end
local state = get('state', 'closed')
local generation = tonumber(get('generation', '0'))
-- every move starts a new generation: outcomes of calls let through before it are dropped
-- and windows of processes start over
-- the reason is kept for other processes: they learn of the move on their next acquire
local function move(to, reason)
    state = to
    generation = generation + 1
    redis.call('DEL', key)
    redis.call('HSET', key, 'state', state, 'generation', generation, 'reason', reason)
    if ttl then
        redis.call('PEXPIRE', key, ttl)
    end
end
local function open(reason)
    move('open', reason)
    redis.call('HSET', key, 'opened_at', string.format('%.17g', now))
    return {'open', reason}
end
"""

# ARGV: time to live, recovery_time, half_open_calls, probe_timeout. Returns {allowed,
# retry_after, generation, probe, transition state, transition reason, state, reason of that
# state}; the reason is '' for a closed circuit without a key.
CIRCUIT_ACQUIRE = (
    _NOW
    + _CIRCUIT
    + """
local recovery_time, half_open_calls = tonumber(ARGV[2]), tonumber(ARGV[3])
local probe_timeout = tonumber(ARGV[4])
local moved = {'', ''}
if state == 'open' then
    -- isolated: open until reset()
    if get('isolated', '0') == '1' then
        return {0, string.format('%.17g', recovery_time), 0, 0, '', '', state, get('reason', '')}
    end
    local reopen_at = tonumber(get('opened_at', '0')) + recovery_time
    if now < reopen_at then
        redis.call('PEXPIRE', key, ttl)
        local retry_after = string.format('%.17g', reopen_at - now)
        return {0, retry_after, 0, 0, '', '', state, get('reason', '')}
    end
    move('half_open', 'recovery_time_passed')
    moved = {'half_open', 'recovery_time_passed'}
end
redis.call('PEXPIRE', key, ttl)
if state == 'half_open' then
    -- probes are counted here, so the limit holds for every process
    local probes = tonumber(get('probes', '0'))
    -- unfinished probes are lost, e.g. their processes died: only the successful ones count
    local lost_at = tonumber(get('probed_at', '0')) + probe_timeout
    if probes >= half_open_calls and now >= lost_at then
        probes = tonumber(get('successes', '0'))
    end
    if probes >= half_open_calls then
        return {0, '0', 0, 0, moved[1], moved[2], state, get('reason', '')}
    end
    redis.call('HSET', key, 'probes', probes + 1, 'probed_at', string.format('%.17g', now))
    return {1, '0', generation, 1, moved[1], moved[2], state, get('reason', '')}
end
return {1, '0', generation, 0, '', '', state, get('reason', '')}
"""
)

# Outcome of a probe. ARGV: time to live, half_open_calls, permit generation, result, 1 if the
# probe ran for probe_timeout or longer. Returns the transition.
CIRCUIT_PROBED = (
    _NOW
    + _CIRCUIT
    + """
local half_open_calls, permit_generation, result = tonumber(ARGV[2]), tonumber(ARGV[3]), ARGV[4]
-- the state changed while the probe ran
if permit_generation ~= generation then
    return {'', ''}
end
-- an ignored probe frees its place for another one; a lost probe may hold no place
if result == 'ignored' then
    if ARGV[5] == '0' then
        redis.call('HINCRBY', key, 'probes', -1)
    end
    return {'', ''}
end
if result == 'failure' then
    return open('probe_failed')
end
if redis.call('HINCRBY', key, 'successes', 1) < half_open_calls then
    return {'', ''}
end
move('closed', 'probes_succeeded')
return {'closed', 'probes_succeeded'}
"""
)

# The window of a process tripped. ARGV: time to live, generation the window counted.
# Returns the transition; nothing if the circuit moved since, e.g. another process opened it.
CIRCUIT_TRIPPED = (
    _NOW
    + _CIRCUIT
    + """
if tonumber(ARGV[2]) ~= generation or state ~= 'closed' then
    return {'', ''}
end
return open('tripped')
"""
)

# Returns the transition; nothing if already isolated.
CIRCUIT_ISOLATE = (
    _NOW
    + _CIRCUIT
    + """
if get('isolated', '0') == '1' then
    return {'', ''}
end
move('open', 'isolated')
redis.call('HSET', key, 'isolated', 1)
return {'open', 'isolated'}
"""
)

# ARGV: time to live. Returns the transition; nothing for a closed circuit.
CIRCUIT_RESET = (
    _NOW
    + _CIRCUIT
    + """
if state == 'closed' then
    return {'', ''}
end
move('closed', 'reset')
return {'closed', 'reset'}
"""
)

SCRIPTS = (
    CACHE_GET,
    CACHE_SET,
    TOKEN_BUCKET,
    SLIDING_WINDOW,
    CIRCUIT_ACQUIRE,
    CIRCUIT_PROBED,
    CIRCUIT_TRIPPED,
    CIRCUIT_ISOLATE,
    CIRCUIT_RESET,
)  # registered by each storage
