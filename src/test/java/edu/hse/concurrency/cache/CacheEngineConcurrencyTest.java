package edu.hse.concurrency.cache;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(10)
class CacheEngineConcurrencyTest {

    @Test
    void closeFinishesAllPendingBeforeReturnWithBlockedCallback() throws Exception {
        var config = new CacheConfig(
                Duration.ofSeconds(1), Duration.ZERO,
                Duration.ofSeconds(5), 2, 8);
        var callbackStarted = new CountDownLatch(1);
        var releaseCallback = new CountDownLatch(1);
        var cache = new AsyncCacheImpl<String, String>(
                config, (key, owner) -> new CompletableFuture<>());

        try {
            var first = cache.get("first");
            var second = cache.get("second");

            first.whenComplete((value, error) -> {
                callbackStarted.countDown();
                awaitUninterruptibly(releaseCallback);
            });

            long startedAt = System.nanoTime();
            cache.close();
            long elapsed = System.nanoTime() - startedAt;

            assertTrue(elapsed < TimeUnit.SECONDS.toNanos(1));
            assertTrue(first.isDone());
            assertTrue(second.isDone());
            assertInstanceOf(IllegalStateException.class,
                    assertThrows(ExecutionException.class,
                            () -> first.get(2, TimeUnit.SECONDS)).getCause());
            assertInstanceOf(IllegalStateException.class,
                    assertThrows(ExecutionException.class,
                            () -> second.get(2, TimeUnit.SECONDS)).getCause());
            assertTrue(callbackStarted.await(2, TimeUnit.SECONDS));
        } finally {
            releaseCallback.countDown();
            cache.close();
        }
    }

    @Test
    void blockedContinuationDoesNotDelayAnotherTimeout() throws Exception {
        var config = new CacheConfig(
                Duration.ofSeconds(1), Duration.ZERO,
                Duration.ofMillis(250), 2, 8);
        var callbackStarted = new CountDownLatch(1);
        var releaseCallback = new CountDownLatch(1);

        try (var cache = new AsyncCacheImpl<String, String>(
                config, (key, owner) -> new CompletableFuture<>())) {
            try {
                var first = cache.get("first");
                first.whenComplete((value, error) -> {
                    callbackStarted.countDown();
                    awaitUninterruptibly(releaseCallback);
                });
                var second = cache.get("second");

                assertInstanceOf(TimeoutException.class,
                        assertThrows(ExecutionException.class,
                                () -> first.get(2, TimeUnit.SECONDS)).getCause());
                assertTrue(callbackStarted.await(2, TimeUnit.SECONDS));
                assertInstanceOf(TimeoutException.class,
                        assertThrows(ExecutionException.class,
                                () -> second.get(2, TimeUnit.SECONDS)).getCause());
            } finally {
                releaseCallback.countDown();
            }
        }
    }

    @Test
    void timeoutRemovesQueuedTaskWithoutCallingLoader() throws Exception {
        var config = new CacheConfig(
                Duration.ofSeconds(1), Duration.ZERO,
                Duration.ofMillis(400), 1, 1);
        var started = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var calls = new AtomicInteger();

        try (var cache = new AsyncCacheImpl<String, String>(config, (key, owner) -> {
            calls.incrementAndGet();
            if (key.equals("busy")) {
                started.countDown();
                release.await();
            }
            return CompletableFuture.completedFuture(key);
        })) {
            try {
                var first = cache.get("busy");
                assertTrue(started.await(2, TimeUnit.SECONDS));
                var queued = cache.get("queued");

                assertInstanceOf(TimeoutException.class,
                        assertThrows(ExecutionException.class,
                                () -> queued.get(2, TimeUnit.SECONDS)).getCause());
                assertEquals(1, calls.get());
                assertInstanceOf(TimeoutException.class,
                        assertThrows(ExecutionException.class,
                                () -> first.get(2, TimeUnit.SECONDS)).getCause());

                release.countDown();
                assertEquals("queued", cache.get("queued").get(2, TimeUnit.SECONDS));
            } finally {
                release.countDown();
            }
        }
    }

    private static void awaitUninterruptibly(CountDownLatch latch) {
        boolean interrupted = false;
        while (true) {
            try {
                latch.await();
                break;
            } catch (InterruptedException ignored) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }
}
