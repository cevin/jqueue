package io.github.cevin.jqueue.redis;

/**
 * Execution mode for the Redis queue driver.
 */
public enum RedisMode {
    /**
     * Laravel-compatible mode: Redis List + ZSet(delayed) + ZSet(reserved) with atomic Lua scripts.
     */
    LUA,
    /**
     * Redis Streams mode: XADD / XGROUP / XREADGROUP / XACK / XAUTOCLAIM with ZSet delayed migration.
     */
    STREAM;

    public static RedisMode fromString(String value) {

        if (value == null || value.isBlank()) {
            return LUA;
        }

        return switch (value.trim().toLowerCase()) {
            case "stream", "streams" -> STREAM;
            default -> LUA;
        };

    }
}
