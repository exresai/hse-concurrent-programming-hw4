package edu.hse.concurrency.cache;

import java.util.concurrent.CompletableFuture;
import java.util.function.LongSupplier;

public class AsyncCacheImpl<K, V> implements AsyncCache<K, V> {

    private final CacheEngine<K, V> engine;

    public AsyncCacheImpl(CacheConfig config, CacheLoader<K, V> loader) {
        this(config, loader, System::nanoTime);
    }

    public AsyncCacheImpl(CacheConfig config, CacheLoader<K, V> loader, LongSupplier nanoTime) {
        engine = new CacheEngine<>(config, loader, nanoTime, this);
    }

    @Override
    public CompletableFuture<V> get(K key) {
        return engine.get(key);
    }

    @Override
    public void close() {
        engine.close();
    }
}
