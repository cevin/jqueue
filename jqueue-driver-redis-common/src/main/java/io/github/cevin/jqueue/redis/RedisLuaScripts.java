package io.github.cevin.jqueue.redis;

/**
 * Atomic Lua scripts for Laravel-style Redis queue operations (List + ZSet delayed + ZSet reserved)
 * and Redis Streams delayed migration.
 */
public final class RedisLuaScripts {

    public static final String RELEASE_LOCK = """
            if redis.call('GET', KEYS[1]) == ARGV[1] then
                return redis.call('DEL', KEYS[1])
            end
            return 0
            """;

    private RedisLuaScripts() {
    }

    /**
     * Migrates all expired items (score <= currentTime) from a source ZSet into a target List.
     * KEYS[1]: from ZSet (delayed or reserved)
     * KEYS[2]: to List (ready queue)
     * ARGV[1]: current unix timestamp in milliseconds
     */
    public static final String MIGRATE_EXPIRED_TO_LIST = """
            local val = redis.call('zrangebyscore', KEYS[1], '-inf', ARGV[1])
            if (next(val) ~= nil) then
                redis.call('zremrangebyrank', KEYS[1], 0, #val - 1)
                for i = 1, #val, 100 do
                    redis.call('rpush', KEYS[2], unpack(val, i, math.min(i + 99, #val)))
                end
            end
            return #val
            """;

    /**
     * Atomically pops the next job from the ready List, increments attempts in the JSON envelope,
     * and moves it into the reserved ZSet with an expiry score.
     * KEYS[1]: ready List
     * KEYS[2]: reserved ZSet
     * ARGV[1]: reservedUntil epoch millis
     * Note: attempts are stored in a companion hash (KEYS[3]) keyed by raw job id to avoid fragile Lua JSON parsing.
     */
    public static final String POP_AND_RESERVE = """
            local job = redis.call('lpop', KEYS[1])
            if not job then
                return false
            end
            redis.call('zadd', KEYS[2], ARGV[1], job)
            local attempts = redis.call('hincrby', KEYS[3], job, 1)
            return {job, tostring(attempts)}
            """;

    /**
     * Atomically removes a job from the reserved ZSet and pushes it back into delayed ZSet (or ready List).
     * KEYS[1]: reserved ZSet
     * KEYS[2]: target ZSet (delayed) or List (ready)
     * ARGV[1]: serialized job body
     * ARGV[2]: availableAt epoch millis (0 means push directly to ready List)
     */
    public static final String RELEASE = """
            redis.call('zrem', KEYS[1], ARGV[1])
            if tonumber(ARGV[2]) <= 0 then
                redis.call('rpush', KEYS[2], ARGV[1])
            else
                redis.call('zadd', KEYS[2], ARGV[2], ARGV[1])
            end
            return 1
            """;

    /**
     * Atomically deletes a job from the reserved ZSet and clears its attempts entry.
     * KEYS[1]: reserved ZSet
     * KEYS[2]: attempts Hash
     * ARGV[1]: serialized job body
     */
    public static final String DELETE_RESERVED = """
            local removed = redis.call('zrem', KEYS[1], ARGV[1])
            redis.call('hdel', KEYS[2], ARGV[1])
            return removed
            """;

    /**
     * Returns combined size of ready List + delayed ZSet + reserved ZSet.
     * KEYS[1]: ready List
     * KEYS[2]: delayed ZSet
     * KEYS[3]: reserved ZSet
     */
    public static final String SIZE = """
            return redis.call('llen', KEYS[1]) + redis.call('zcard', KEYS[2]) + redis.call('zcard', KEYS[3])
            """;

    /**
     * Migrates expired delayed jobs from a ZSet into a Redis Stream via XADD.
     * KEYS[1]: delayed ZSet
     * KEYS[2]: target Stream key
     * ARGV[1]: current unix timestamp in milliseconds
     * ARGV[2]: stream payload field name (e.g. "payload")
     */
    public static final String MIGRATE_EXPIRED_TO_STREAM = """
            local val = redis.call('zrangebyscore', KEYS[1], '-inf', ARGV[1])
            for i = 1, #val do
                redis.call('xadd', KEYS[2], '*', ARGV[2], val[i])
                redis.call('zrem', KEYS[1], val[i])
            end
            return #val
            """;

    // XPENDING returns [entry id, owner, idle millis, delivery count].
    private static final String READ_STREAM_OWNER = """
            local pending = redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[2], ARGV[2], 1)
            if #pending == 0 or pending[1][2] ~= ARGV[3] then
                return 0
            end
            """;

    public static final String STREAM_DELIVERIES = READ_STREAM_OWNER + "return pending[1][4]";

    /**
     * KEYS: stream, optional delayed set. ARGV: group, id, owner, delivery count,
     * delete flag, optional retry payload, due millis (0 = immediate), payload field.
     * A failed write must leave the original pending, since Lua errors do not undo writes.
     */
    public static final String FINISH_STREAM_ENTRY = READ_STREAM_OWNER + """
            if pending[1][4] ~= tonumber(ARGV[4]) then
                return 0
            end
            if ARGV[6] then
                if tonumber(ARGV[7]) > 0 then
                    redis.call('ZADD', KEYS[2], ARGV[7], ARGV[6])
                else
                    redis.call('XADD', KEYS[1], '*', ARGV[8], ARGV[6])
                end
            end
            redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
            if ARGV[5] == '1' then
                redis.call('XDEL', KEYS[1], ARGV[2])
            end
            return 1
            """;

    /**
     * Atomically claims and removes up to ARGV[2] due delayed payloads
     * (score <= ARGV[1]) from a ZSet, used by {@link RedisDelayedJobStore}.
     * KEYS[1]: delayed ZSet
     * ARGV[1]: current unix timestamp in seconds
     * ARGV[2]: max items to claim
     */
    public static final String CLAIM_DUE_DELAYED = """
            local val = redis.call('zrangebyscore', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[2]))
            if (#val > 0) then
                redis.call('zrem', KEYS[1], unpack(val))
            end
            return val
            """;
}
