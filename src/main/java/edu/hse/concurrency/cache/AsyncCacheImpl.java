package edu.hse.concurrency.cache;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.*;
import java.util.function.LongSupplier;

public class AsyncCacheImpl<K, V> implements AsyncCache<K, V> {
    private final Object lock = new Object();
    private final HashSet<CompletableFuture<V>> outstanding = new HashSet<>();
    private final Map<K, Entry> entries = new HashMap<>();
    private final CacheLoader<K, V> loader;
    private final LongSupplier clock;
    private final long fresh, lifetime, timeout;
    private final ThreadPoolExecutor workers;
    private final ScheduledThreadPoolExecutor timer;
    private boolean closed;

    private final class Entry {
        V value;
        long published;
        Attempt attempt;
    }

    public AsyncCacheImpl(CacheConfig config, CacheLoader<K, V> loader) {
        this(config, loader, System::nanoTime);
    }

    public AsyncCacheImpl(CacheConfig config, CacheLoader<K, V> loader, LongSupplier nanoTime) {
        Objects.requireNonNull(config);
        this.loader = Objects.requireNonNull(loader);
        clock = Objects.requireNonNull(nanoTime);
        fresh = config.freshTtl().toNanos();
        lifetime = fresh + config.staleTtl().toNanos();
        timeout = config.loadTimeout().toNanos();
        workers = new ThreadPoolExecutor(config.workers(), config.workers(), 0, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(config.queueCapacity()), new ThreadPoolExecutor.AbortPolicy());
        timer = new ScheduledThreadPoolExecutor(1);
        timer.setRemoveOnCancelPolicy(true);
    }

    private final class Attempt implements Runnable {
        final K key;
        final Entry entry;
        final long deadline = System.nanoTime() + timeout;
        final ArrayList<CompletableFuture<V>> callers = new ArrayList<>();
        ScheduledFuture<?> alarm;
        boolean started;

        Attempt(K key, Entry entry) {
            this.key = key;
            this.entry = entry;
        }

        void finish(V value, Throwable error, boolean timeoutSignal) {
            ArrayList<CompletableFuture<V>> pending;
            synchronized (lock) {
                if (entry.attempt != this || closed) return;
                if (timeoutSignal || System.nanoTime() - deadline >= 0) {
                    error = new TimeoutException();
                    if (!started) workers.remove(this);
                }
                if (!timeoutSignal || !started) {
                    entry.attempt = null;
                    alarm.cancel(false);
                    if (error == null) {
                        entry.value = value;
                        entry.published = clock.getAsLong();
                    } else if (entry.value == null) {
                        entries.remove(key);
                    }
                }
                pending = new ArrayList<>(callers);
                callers.clear();
            }
            while (error instanceof CompletionException && error.getCause() != null) {
                error = error.getCause();
            }
            Throwable cause = error;
            for (var caller : pending) {
                Thread.startVirtualThread(() -> {
                    if (cause == null) caller.complete(value);
                    else caller.completeExceptionally(cause);
                });
            }
        }

        @Override
        public void run() {
            synchronized (lock) {
                if (closed || entry.attempt != this) return;
                started = System.nanoTime() - deadline < 0;
            }
            if (!started) {
                finish(null, null, true);
                return;
            }
            try {
                loader.load(key, AsyncCacheImpl.this).whenComplete((value, error) -> {
                    if (value == null && error == null) error = new NullPointerException("loader value");
                    finish(value, error, false);
                });
            } catch (Throwable error) {
                finish(null, error, false);
            }
        }
    }

    @Override
    public CompletableFuture<V> get(K key) {
        Objects.requireNonNull(key);
        synchronized (lock) {
            if (closed) return CompletableFuture.failedFuture(new IllegalStateException("closed"));
            Entry entry = entries.computeIfAbsent(key, ignored -> new Entry());
            long age = entry.value == null ? lifetime : clock.getAsLong() - entry.published;
            if (age < fresh) return CompletableFuture.completedFuture(entry.value);
            boolean stale = age < lifetime;
            if (entry.attempt == null) {
                Attempt attempt = new Attempt(key, entry);
                entry.attempt = attempt;
                try {
                    workers.execute(attempt);
                    attempt.alarm = timer.schedule(() -> attempt.finish(null, null, true),
                            attempt.deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
                } catch (RejectedExecutionException error) {
                    entry.attempt = null;
                    if (entry.value == null) entries.remove(key);
                    return stale ? CompletableFuture.completedFuture(entry.value)
                            : CompletableFuture.failedFuture(error);
                }
            }
            if (stale) return CompletableFuture.completedFuture(entry.value);
            if (System.nanoTime() - entry.attempt.deadline >= 0)
                return CompletableFuture.failedFuture(new TimeoutException());
            var caller = new CompletableFuture<V>();
            outstanding.add(caller);
            caller.whenComplete((value, error) -> {
                synchronized (lock) {
                    outstanding.remove(caller);
                }
            });
            entry.attempt.callers.add(caller);
            return caller;
        }
    }

    @Override
    public void close() {
        var pending = new ArrayList<CompletableFuture<V>>();
        synchronized (lock) {
            if (closed) return;
            closed = true;
            pending.addAll(outstanding);
            outstanding.clear();
            for (Entry entry : entries.values()) {
                if (entry.attempt != null) {
                    entry.attempt.callers.clear();
                    entry.attempt.alarm.cancel(false);
                }
            }
            entries.clear();
        }
        workers.shutdownNow();
        timer.shutdownNow();
        for (var caller : pending) caller.completeExceptionally(new IllegalStateException("closed"));
    }
}
