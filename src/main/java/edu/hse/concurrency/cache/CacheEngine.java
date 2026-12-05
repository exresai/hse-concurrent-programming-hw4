package edu.hse.concurrency.cache;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;

final class CacheEngine<K, V> {

    private final Object lock = new Object();
    private final Map<K, Slot> entries = new HashMap<>();
    private final Set<CompletableFuture<V>> outstanding = new HashSet<>();
    private final CacheLoader<K, V> loader;
    private final AsyncCache<K, V> owner;
    private final LongSupplier clock;
    private final long freshNanos;
    private final long lifetimeNanos;
    private final long timeoutNanos;
    private final ThreadPoolExecutor workers;
    private final ScheduledThreadPoolExecutor scheduler;
    private boolean closed;

    CacheEngine(CacheConfig config, CacheLoader<K, V> loader,
                LongSupplier clock, AsyncCache<K, V> owner) {
        Objects.requireNonNull(config, "config");
        this.loader = Objects.requireNonNull(loader, "loader");
        this.clock = Objects.requireNonNull(clock, "nanoTime");
        this.owner = Objects.requireNonNull(owner, "owner");

        freshNanos = config.freshTtl().toNanos();
        lifetimeNanos = freshNanos + config.staleTtl().toNanos();
        timeoutNanos = config.loadTimeout().toNanos();

        AtomicInteger nextWorker = new AtomicInteger();
        ThreadFactory workerFactory = runnable -> daemonThread(
                runnable, "async-cache-loader-" + nextWorker.incrementAndGet());

        workers = new ThreadPoolExecutor(
                config.workers(),
                config.workers(),
                0L,
                TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(config.queueCapacity()),
                workerFactory,
                new ThreadPoolExecutor.AbortPolicy()
        );

        scheduler = new ScheduledThreadPoolExecutor(
                1, runnable -> daemonThread(runnable, "async-cache-timeouts"));
        scheduler.setRemoveOnCancelPolicy(true);
    }

    CompletableFuture<V> get(K key) {
        Objects.requireNonNull(key, "key");

        synchronized (lock) {
            if (closed) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException("Cache is closed"));
            }

            Slot slot = entries.computeIfAbsent(key, ignored -> new Slot());

            if (slot.value != null) {
                long age = clock.getAsLong() - slot.publishedAt;

                if (age < freshNanos) {
                    return CompletableFuture.completedFuture(slot.value);
                }

                if (age < lifetimeNanos) {
                    if (slot.attempt == null) {
                        start(key, slot, null);
                    }
                    return CompletableFuture.completedFuture(slot.value);
                }
            }

            if (slot.attempt != null) {
                Attempt attempt = slot.attempt;
                if (attempt.timedOut
                        || System.nanoTime() - attempt.submittedAt >= timeoutNanos) {
                    return CompletableFuture.failedFuture(
                            new TimeoutException("Cache load timed out"));
                }
                return attach(attempt);
            }

            CompletableFuture<V> result = new CompletableFuture<>();
            RejectedExecutionException rejection = start(key, slot, result);

            if (rejection != null) {
                return CompletableFuture.failedFuture(rejection);
            }

            outstanding.add(result);
            return result;
        }
    }

    void close() {
        List<CompletableFuture<V>> pending;

        synchronized (lock) {
            if (closed) {
                return;
            }

            closed = true;
            pending = new ArrayList<>(outstanding);
            outstanding.clear();

            for (Slot slot : entries.values()) {
                Attempt attempt = slot.attempt;
                slot.attempt = null;
                if (attempt != null) {
                    if (attempt.timeoutTask != null) {
                        attempt.timeoutTask.cancel(false);
                    }
                    attempt.waiters.clear();
                }
            }

            entries.clear();
        }

        workers.shutdownNow();
        scheduler.shutdownNow();

        IllegalStateException failure = new IllegalStateException("Cache is closed");
        CountDownLatch completed = new CountDownLatch(pending.size());

        for (CompletableFuture<V> future : pending) {
            future.whenCompleteAsync(
                    (value, error) -> completed.countDown(),
                    task -> Thread.startVirtualThread(task)
            );
            Thread.startVirtualThread(() -> future.completeExceptionally(failure));
        }

        boolean interrupted = false;
        while (true) {
            try {
                completed.await();
                break;
            } catch (InterruptedException ignored) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private CompletableFuture<V> attach(Attempt attempt) {
        CompletableFuture<V> future = new CompletableFuture<>();
        attempt.waiters.add(future);
        outstanding.add(future);
        return future;
    }

    private RejectedExecutionException start(
            K key, Slot slot, CompletableFuture<V> first) {
        Attempt attempt = new Attempt(key, slot);
        if (first != null) {
            attempt.waiters.add(first);
        }

        slot.attempt = attempt;
        attempt.submittedAt = System.nanoTime();
        attempt.task = () -> execute(attempt);

        try {
            workers.execute(attempt.task);
            long left = Math.max(
                    0L, timeoutNanos - (System.nanoTime() - attempt.submittedAt));
            attempt.timeoutTask = scheduler.schedule(
                    () -> onTimeout(attempt), left, TimeUnit.NANOSECONDS);
            return null;
        } catch (RejectedExecutionException rejected) {
            slot.attempt = null;
            workers.remove(attempt.task);
            attempt.waiters.clear();
            return rejected;
        }
    }

    private void execute(Attempt attempt) {
        synchronized (lock) {
            if (closed || attempt.slot.attempt != attempt || attempt.timedOut) {
                return;
            }
            attempt.started = true;
        }

        CompletionStage<V> stage;
        try {
            stage = Objects.requireNonNull(
                    loader.load(attempt.key, owner), "Loader returned null stage");
        } catch (Throwable failure) {
            finish(attempt, null, failure);
            return;
        }

        try {
            stage.whenComplete((value, error) -> finish(attempt, value, error));
        } catch (Throwable failure) {
            finish(attempt, null, failure);
        }
    }

    private void onTimeout(Attempt attempt) {
        List<CompletableFuture<V>> pending;

        synchronized (lock) {
            if (attempt.slot.attempt != attempt || attempt.timedOut) {
                return;
            }

            attempt.timedOut = true;
            pending = new ArrayList<>(attempt.waiters);
            attempt.waiters.clear();

            if (!attempt.started) {
                attempt.slot.attempt = null;
                workers.remove(attempt.task);
            }
        }

        deliverAsync(pending, null, new TimeoutException("Cache load timed out"));
    }

    private void finish(Attempt attempt, V value, Throwable failure) {
        long finishedAt = System.nanoTime();
        Throwable problem = unwrap(failure);
        if (problem == null && value == null) {
            problem = new NullPointerException("Loader returned null value");
        }

        List<CompletableFuture<V>> pending;

        synchronized (lock) {
            if (attempt.slot.attempt != attempt) {
                return;
            }

            attempt.slot.attempt = null;
            if (attempt.timeoutTask != null) {
                attempt.timeoutTask.cancel(false);
            }

            pending = new ArrayList<>(attempt.waiters);
            attempt.waiters.clear();

            if (attempt.timedOut
                    || finishedAt - attempt.submittedAt >= timeoutNanos) {
                problem = new TimeoutException("Cache load timed out");
            } else if (!closed && problem == null) {
                try {
                    attempt.slot.publishedAt = clock.getAsLong();
                    attempt.slot.value = value;
                } catch (Throwable clockFailure) {
                    problem = clockFailure;
                }
            }
        }

        deliverAsync(pending, value, problem);
    }

    private void deliverAsync(
            List<CompletableFuture<V>> pending, V value, Throwable problem) {
        for (CompletableFuture<V> future : pending) {
            Thread.startVirtualThread(() -> {
                Throwable outcome;
                synchronized (lock) {
                    outcome = closed
                            ? new IllegalStateException("Cache is closed")
                            : problem;
                }

                try {
                    if (outcome == null) {
                        future.complete(value);
                    } else {
                        future.completeExceptionally(outcome);
                    }
                } finally {
                    synchronized (lock) {
                        outstanding.remove(future);
                    }
                }
            });
        }
    }

    private static Throwable unwrap(Throwable problem) {
        while (problem instanceof CompletionException
                && problem.getCause() != null) {
            problem = problem.getCause();
        }
        return problem;
    }

    private static Thread daemonThread(Runnable runnable, String name) {
        Thread thread = new Thread(runnable, name);
        thread.setDaemon(true);
        return thread;
    }

    private final class Slot {
        private V value;
        private long publishedAt;
        private Attempt attempt;
    }

    private final class Attempt {
        private final K key;
        private final Slot slot;
        private final List<CompletableFuture<V>> waiters = new ArrayList<>();
        private long submittedAt;
        private Runnable task;
        private ScheduledFuture<?> timeoutTask;
        private boolean started;
        private boolean timedOut;

        private Attempt(K key, Slot slot) {
            this.key = key;
            this.slot = slot;
        }
    }
}
