package io.github.cevin.jqueue.redis;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class RedisCommonTest {

    @Mock
    private RedisClientAdapter clientAdapter;

    @Test
    void redisDelayedJobStoreStoresAndAtomicallyClaimsDue() {
        RedisDelayedJobStore store = new RedisDelayedJobStore(clientAdapter, "delay:");
        store.store("orders", "{\"id\":\"1\"}", 1000L);
        verify(clientAdapter).zadd("delay:orders", 1000.0d, "{\"id\":\"1\"}");

        when(clientAdapter.evalList(eq(RedisLuaScripts.CLAIM_DUE_DELAYED), eq(List.of("delay:orders")), eq(List.of("1001", "50"))))
                .thenReturn(List.of("{\"id\":\"1\"}"));

        List<String> claimed = store.claimDue("orders", 1001L, 50);
        assertEquals(List.of("{\"id\":\"1\"}"), claimed);

        when(clientAdapter.zcard("delay:orders")).thenReturn(0L);
        assertEquals(0L, store.count("orders"));
    }

    @Test
    void redisJobLockProviderChecksConflictAcquiresAndReleases() {
        RedisJobLockProvider lockProvider = new RedisJobLockProvider(clientAdapter, "lock:");
        when(clientAdapter.exists("lock:job:1")).thenReturn(false, true);
        when(clientAdapter.setIfAbsent("lock:job:1", "owner", 5000L)).thenReturn(true, false);

        assertFalse(lockProvider.isConflict("job:1"));
        assertTrue(lockProvider.acquire("job:1", "owner", Duration.ofSeconds(5)));
        assertTrue(lockProvider.isConflict("job:1"));
        assertFalse(lockProvider.acquire("job:1", "owner", Duration.ofSeconds(5)));

        lockProvider.release("job:1", "owner");
        verify(clientAdapter).evalLong(RedisLuaScripts.RELEASE_LOCK, List.of("lock:job:1"), List.of("owner"));
    }
}
