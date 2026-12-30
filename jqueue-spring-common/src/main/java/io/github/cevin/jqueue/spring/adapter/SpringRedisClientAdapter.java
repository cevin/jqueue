package io.github.cevin.jqueue.spring.adapter;

import io.github.cevin.jqueue.redis.RedisClientAdapter;
import org.springframework.data.domain.Range;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.connection.RedisStreamCommands;
import org.springframework.data.redis.connection.RedisStringCommands;
import org.springframework.data.redis.connection.ReturnType;
import org.springframework.data.redis.core.types.Expiration;
import org.springframework.data.redis.connection.stream.ByteRecord;
import org.springframework.data.redis.connection.stream.Consumer;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.PendingMessage;
import org.springframework.data.redis.connection.stream.PendingMessages;
import org.springframework.data.redis.connection.stream.ReadOffset;
import org.springframework.data.redis.connection.stream.RecordId;
import org.springframework.data.redis.connection.stream.StreamOffset;
import org.springframework.data.redis.connection.stream.StreamReadOptions;
import org.springframework.data.redis.connection.stream.StreamRecords;
import org.springframework.data.redis.core.RedisConnectionUtils;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * {@link RedisClientAdapter} backed by Spring Data Redis {@link RedisConnectionFactory}.
 * Works seamlessly whether the Spring Boot application uses Lettuce or Jedis underneath,
 * reusing the existing managed connection pool without creating a duplicate {@code JedisPool}.
 */
public class SpringRedisClientAdapter implements RedisClientAdapter {

    private final RedisConnectionFactory connectionFactory;

    public SpringRedisClientAdapter(RedisConnectionFactory connectionFactory) {
        this.connectionFactory = Objects.requireNonNull(connectionFactory, "connectionFactory must not be null");
    }

    public RedisConnectionFactory getConnectionFactory() {
        return connectionFactory;
    }

    private <R> R execute(ConnectionCallback<R> callback) {

        RedisConnection conn = RedisConnectionUtils.getConnection(connectionFactory);

        try {
            return callback.doInRedis(conn);
        } finally {
            RedisConnectionUtils.releaseConnection(conn, connectionFactory);
        }

    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static String str(byte[] value) {
        return value == null ? null : new String(value, StandardCharsets.UTF_8);
    }

    private byte[][] packKeysAndArgs(List<String> keys, List<String> args) {

        byte[][] packed = new byte[keys.size() + args.size()][];
        int i = 0;

        for (String key : keys) {
            packed[i++] = bytes(key);
        }

        for (String arg : args) {
            packed[i++] = bytes(arg);
        }

        return packed;

    }

    @Override
    public long rpush(String key, String value) {

        return execute(conn -> {
            Long res = conn.listCommands().rPush(bytes(key), bytes(value));
            return res == null ? 0L : res;
        });

    }

    @Override
    public long zadd(String key, double score, String member) {
        return execute(conn -> Boolean.TRUE.equals(conn.zSetCommands().zAdd(bytes(key), score, bytes(member))) ? 1L : 0L);
    }

    @Override
    public long zcard(String key) {

        return execute(conn -> {
            Long res = conn.zSetCommands().zCard(bytes(key));
            return res == null ? 0L : res;
        });

    }

    @Override
    public List<String> evalList(String script, List<String> keys, List<String> args) {

        return execute(conn -> {
            Object res = conn.scriptingCommands().eval(
                    bytes(script), ReturnType.MULTI, keys.size(), packKeysAndArgs(keys, args)
            );

            if (!(res instanceof List<?> list) || list.isEmpty()) {
                return null;
            }

            List<String> out = new ArrayList<>(list.size());

            for (Object item : list) {
                if (item instanceof byte[] b) {
                    out.add(str(b));
                } else if (item != null) {
                    out.add(String.valueOf(item));
                }
            }

            return out;
        });

    }

    @Override
    public long evalLong(String script, List<String> keys, List<String> args) {

        return execute(conn -> {
            Long res = conn.scriptingCommands().eval(
                    bytes(script), ReturnType.INTEGER, keys.size(), packKeysAndArgs(keys, args)
            );
            return res == null ? 0L : res;
        });

    }

    @Override
    public long hincrBy(String key, String field, long delta) {

        return execute(conn -> {
            Long res = conn.hashCommands().hIncrBy(bytes(key), bytes(field), delta);
            return res == null ? 0L : res;
        });

    }

    @Override
    public String xadd(String key, String field, String value) {

        return execute(conn -> {
            MapRecord<byte[], byte[], byte[]> record = StreamRecords.rawBytes(Map.of(bytes(field), bytes(value)))
                    .withStreamKey(bytes(key));
            RecordId id = conn.streamCommands().xAdd(record);
            return id == null ? null : id.getValue();
        });

    }

    @Override
    public void xgroupCreate(String key, String group, String startId, boolean mkStream) {

        execute(conn -> {
            try {
                conn.streamCommands().xGroupCreate(bytes(key), group, ReadOffset.from(startId), mkStream);
            } catch (RuntimeException ex) {
                if (!isBusyGroup(ex)) {
                    throw ex;
                }
            }
            return null;
        });

    }

    private static boolean isBusyGroup(Throwable ex) {

        Throwable curr = ex;

        while (curr != null) {
            String msg = curr.getMessage();

            if (msg != null && msg.contains("BUSYGROUP")) {
                return true;
            }

            curr = curr.getCause();
        }

        return false;

    }

    @Override
    @SuppressWarnings("unchecked")
    public List<StreamMessage> xreadGroup(String group, String consumer, String key, int count, long blockMillis) {

        return execute(conn -> {
            StreamReadOptions options = StreamReadOptions.empty().count(count);

            if (blockMillis > 0) {
                options = options.block(Duration.ofMillis(blockMillis));
            }

            List<ByteRecord> records = conn.streamCommands().xReadGroup(
                    Consumer.from(group, consumer),
                    options,
                    StreamOffset.create(bytes(key), ReadOffset.lastConsumed())
            );

            if (records == null || records.isEmpty()) {
                return List.of();
            }

            List<StreamMessage> out = new ArrayList<>(records.size());

            for (ByteRecord record : records) {
                out.add(toStreamMessage(record));
            }

            return out;
        });

    }

    @Override
    public long xack(String key, String group, String id) {

        return execute(conn -> {
            Long res = conn.streamCommands().xAck(bytes(key), group, RecordId.of(id));
            return res == null ? 0L : res;
        });

    }

    @Override
    public long xdel(String key, String id) {

        return execute(conn -> {
            Long res = conn.streamCommands().xDel(bytes(key), RecordId.of(id));
            return res == null ? 0L : res;
        });

    }

    @Override
    public long xlen(String key) {

        return execute(conn -> {
            Long res = conn.streamCommands().xLen(bytes(key));
            return res == null ? 0L : res;
        });

    }

    @Override
    public boolean setIfAbsent(String key, String value, long ttlMillis) {

        return execute(conn -> Boolean.TRUE.equals(conn.stringCommands().set(
                bytes(key),
                bytes(value),
                Expiration.milliseconds(Math.max(1L, ttlMillis)),
                RedisStringCommands.SetOption.SET_IF_ABSENT
        )));

    }

    @Override
    public boolean exists(String key) {
        return execute(conn -> Boolean.TRUE.equals(conn.keyCommands().exists(bytes(key))));
    }

    @Override
    public long deleteKey(String key) {

        return execute(conn -> {
            Long res = conn.keyCommands().del(bytes(key));
            return res == null ? 0L : res;
        });

    }

    @Override
    public StreamMessage claimExpired(String key, String group, String consumer, long minIdleMillis) {

        if (minIdleMillis <= 0) {
            return null;
        }

        return execute(conn -> {
            byte[] keyBytes = bytes(key);
            PendingMessages pending = conn.streamCommands().xPending(
                    keyBytes,
                    group,
                    Range.unbounded(),
                    1L
            );

            if (pending == null || pending.isEmpty()) {
                return null;
            }

            PendingMessage candidate = pending.get(0);

            if (candidate.getElapsedTimeSinceLastDelivery().toMillis() < minIdleMillis) {
                return null;
            }

            List<ByteRecord> claimed = conn.streamCommands().xClaim(
                    keyBytes,
                    group,
                    consumer,
                    RedisStreamCommands.XClaimOptions.minIdle(Duration.ofMillis(minIdleMillis))
                            .ids(candidate.getId())
            );

            if (claimed == null || claimed.isEmpty()) {
                return null;
            }

            return toStreamMessage(claimed.get(0));
        });

    }

    @Override
    public Long xpendingDeliveryCount(String key, String group, String id, String consumer) {

        return execute(conn -> {
            try {

                PendingMessages pending = conn.streamCommands().xPending(
                        bytes(key),
                        Consumer.from(group, consumer),
                        Range.closed(id, id),
                        1L
                );

                if (pending != null && !pending.isEmpty()) {
                    return Math.max(1L, pending.get(0).getTotalDeliveryCount());
                }

            } catch (Exception ignored) {
                // The queue can query the pending entry via Lua.
            }
            return null;
        });

    }

    private StreamMessage toStreamMessage(ByteRecord record) {

        Map<String, String> fields = new LinkedHashMap<>();
        record.getValue().forEach((k, v) -> fields.put(str(k), str(v)));
        return new StreamMessage(record.getId().getValue(), fields);

    }

    @FunctionalInterface
    private interface ConnectionCallback<R> {
        R doInRedis(RedisConnection connection);
    }
}
