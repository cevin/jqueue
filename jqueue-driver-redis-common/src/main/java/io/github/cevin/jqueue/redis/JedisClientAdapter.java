package io.github.cevin.jqueue.redis;

import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.StreamEntryID;
import redis.clients.jedis.exceptions.JedisDataException;
import redis.clients.jedis.params.XAutoClaimParams;
import redis.clients.jedis.params.XPendingParams;
import redis.clients.jedis.params.XReadGroupParams;
import redis.clients.jedis.params.SetParams;
import redis.clients.jedis.resps.StreamEntry;
import redis.clients.jedis.resps.StreamPendingEntry;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * {@link RedisClientAdapter} backed by a {@link JedisPool} or a single externally managed {@link Jedis}.
 */
public class JedisClientAdapter implements RedisClientAdapter {

    private final JedisPool pool;
    private final boolean ownsPool;
    private final Jedis singleJedis;

    public JedisClientAdapter(JedisPool pool, boolean ownsPool) {

        this.pool = Objects.requireNonNull(pool, "pool must not be null");
        this.ownsPool = ownsPool;
        this.singleJedis = null;

    }

    public JedisClientAdapter(Jedis singleJedis) {

        this.singleJedis = Objects.requireNonNull(singleJedis, "jedis must not be null");
        this.pool = null;
        this.ownsPool = false;

    }

    public JedisPool getPool() {
        return pool;
    }

    private <R> R execute(JedisFunction<R> fn) {

        if (singleJedis != null) {
            return fn.apply(singleJedis);
        }

        try (Jedis jedis = pool.getResource()) {
            return fn.apply(jedis);
        }

    }

    @Override
    public long rpush(String key, String value) {
        return execute(j -> j.rpush(key, value));
    }

    @Override
    public long zadd(String key, double score, String member) {
        return execute(j -> j.zadd(key, score, member));
    }

    @Override
    public long zcard(String key) {
        return execute(j -> j.zcard(key));
    }

    @Override
    public List<String> evalList(String script, List<String> keys, List<String> args) {

        return execute(j -> {
            Object res = j.eval(script, keys, args);

            if (!(res instanceof List<?> list) || list.isEmpty()) {
                return null;
            }

            List<String> out = new ArrayList<>(list.size());

            for (Object item : list) {
                out.add(String.valueOf(item));
            }

            return out;
        });

    }

    @Override
    public long evalLong(String script, List<String> keys, List<String> args) {

        return execute(j -> {
            Object res = j.eval(script, keys, args);
            return res instanceof Number n ? n.longValue() : 0L;
        });

    }

    @Override
    public long hincrBy(String key, String field, long delta) {
        return execute(j -> j.hincrBy(key, field, delta));
    }

    @Override
    public String xadd(String key, String field, String value) {

        return execute(j -> {
            StreamEntryID id = j.xadd(key, StreamEntryID.NEW_ENTRY, Map.of(field, value));
            return id.toString();
        });

    }

    @Override
    public void xgroupCreate(String key, String group, String startId, boolean mkStream) {

        execute(j -> {
            try {
                j.xgroupCreate(key, group, new StreamEntryID(startId), mkStream);
            } catch (JedisDataException ex) {
                if (ex.getMessage() == null || !ex.getMessage().contains("BUSYGROUP")) {
                    throw ex;
                }
            }
            return null;
        });

    }

    @Override
    public List<StreamMessage> xreadGroup(String group, String consumer, String key, int count, long blockMillis) {

        return execute(j -> {
            XReadGroupParams params = XReadGroupParams.xReadGroupParams().count(count);

            if (blockMillis > 0) {
                params.block((int) blockMillis);
            }

            List<Map.Entry<String, List<StreamEntry>>> results = j.xreadGroup(
                    group,
                    consumer,
                    params,
                    Collections.singletonMap(key, StreamEntryID.XREADGROUP_UNDELIVERED_ENTRY)
            );

            if (results == null || results.isEmpty()) {
                return List.of();
            }

            List<StreamEntry> entries = results.get(0).getValue();

            if (entries == null || entries.isEmpty()) {
                return List.of();
            }

            List<StreamMessage> messages = new ArrayList<>(entries.size());

            for (StreamEntry entry : entries) {
                messages.add(new StreamMessage(entry.getID().toString(), entry.getFields()));
            }

            return messages;
        });

    }

    @Override
    public long xack(String key, String group, String id) {
        return execute(j -> j.xack(key, group, new StreamEntryID(id)));
    }

    @Override
    public long xdel(String key, String id) {
        return execute(j -> j.xdel(key, new StreamEntryID(id)));
    }

    @Override
    public long xlen(String key) {
        return execute(j -> j.xlen(key));
    }

    @Override
    public boolean setIfAbsent(String key, String value, long ttlMillis) {

        return execute(j -> {
            SetParams params = SetParams.setParams().nx().px(Math.max(1L, ttlMillis));
            return "OK".equalsIgnoreCase(j.set(key, value, params));
        });

    }

    @Override
    public boolean exists(String key) {
        return execute(j -> j.exists(key));
    }

    @Override
    public long deleteKey(String key) {
        return execute(j -> j.del(key));
    }

    @Override
    public StreamMessage claimExpired(String key, String group, String consumer, long minIdleMillis) {

        if (minIdleMillis <= 0) {
            return null;
        }

        return execute(j -> {
            XAutoClaimParams params = XAutoClaimParams.xAutoClaimParams().count(1);
            Map.Entry<StreamEntryID, List<StreamEntry>> claimed = j.xautoclaim(
                    key, group, consumer, minIdleMillis, new StreamEntryID("0-0"), params
            );

            if (claimed == null || claimed.getValue() == null || claimed.getValue().isEmpty()) {
                return null;
            }

            StreamEntry entry = claimed.getValue().get(0);
            return new StreamMessage(entry.getID().toString(), entry.getFields());
        });

    }

    @Override
    public Long xpendingDeliveryCount(String key, String group, String id, String consumer) {

        return execute(j -> {
            try {

                StreamEntryID entryId = new StreamEntryID(id);
                List<StreamPendingEntry> pending = j.xpending(
                        key,
                        group,
                        XPendingParams.xPendingParams()
                                .start(entryId)
                                .end(entryId)
                                .count(1)
                                .consumer(consumer)
                );

                if (pending != null && !pending.isEmpty()) {
                    return Math.max(1L, pending.get(0).getDeliveredTimes());
                }

            } catch (Exception ignored) {
                // The queue can query the pending entry via Lua.
            }
            return null;
        });

    }

    @Override
    public void close() {

        if (ownsPool && pool != null && !pool.isClosed()) {
            pool.close();
        }

    }

    @FunctionalInterface
    private interface JedisFunction<R> {
        R apply(Jedis jedis);
    }
}
