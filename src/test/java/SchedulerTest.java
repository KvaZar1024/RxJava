import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class SchedulerTest {

    private static final long TIMEOUT_SECONDS = 5;

    private final IOThreadScheduler ioScheduler = new IOThreadScheduler();
    private final ComputationScheduler computationScheduler = new ComputationScheduler();
    private final SingleThreadScheduler singleScheduler = new SingleThreadScheduler();

    @AfterEach
    void shutdownSchedulers() {
        ioScheduler.shutdown();
        computationScheduler.shutdown();
        singleScheduler.shutdown();
    }

    private static class AsyncCollector<T> implements Observer<T> {
        final List<T> items = Collections.synchronizedList(new ArrayList<>());
        final AtomicReference<String> onNextThread = new AtomicReference<>();
        final AtomicReference<Throwable> error = new AtomicReference<>();
        final CountDownLatch latch;

        AsyncCollector(int expectedItems) {
            this.latch = new CountDownLatch(expectedItems);
        }

        @Override
        public void onNext(T item) {
            onNextThread.compareAndSet(null, Thread.currentThread().getName());
            items.add(item);
            latch.countDown();
        }

        @Override
        public void onError(Throwable t) {
            error.set(t);
            while (latch.getCount() > 0) latch.countDown();
        }

        @Override
        public void onComplete() {
            while (latch.getCount() > 0) latch.countDown();
        }

        boolean await() throws InterruptedException {
            return latch.await(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }
    }

    @SafeVarargs
    private static <T> Observable<T> of(T... values) {
        return Observable.create(emitter -> {
            for (T v : values) {
                if (emitter.isDisposed()) return;
                emitter.onNext(v);
            }
            emitter.onComplete();
        });
    }

    @Test
    void subscribeOn_IOThreadScheduler_runsSourceOnDifferentThread() throws InterruptedException {
        String callingThread = Thread.currentThread().getName();
        AtomicReference<String> sourceThread = new AtomicReference<>();
        CountDownLatch latch = new CountDownLatch(1);

        Observable.<Integer>create(emitter -> {
            sourceThread.set(Thread.currentThread().getName());
            emitter.onNext(1);
            emitter.onComplete();
        })
        .subscribeOn(ioScheduler)
        .subscribe(new Observer<>() {
            @Override public void onNext(Integer item) {}
            @Override public void onError(Throwable t) { latch.countDown(); }
            @Override public void onComplete()         { latch.countDown(); }
        });

        assertTrue(latch.await(TIMEOUT_SECONDS, TimeUnit.SECONDS),
                "Observable did not complete in time");
        assertNotNull(sourceThread.get());
        assertNotEquals(callingThread, sourceThread.get(),
                "Source must run on an IO thread, not the calling thread");
        assertTrue(sourceThread.get().startsWith("io-thread-"),
                "Expected thread name starting with 'io-thread-', got: " + sourceThread.get());
    }

    @Test
    void subscribeOn_ComputationScheduler_runsSourceOnComputationThread() throws InterruptedException {
        AtomicReference<String> sourceThread = new AtomicReference<>();
        CountDownLatch latch = new CountDownLatch(1);

        Observable.<Integer>create(emitter -> {
            sourceThread.set(Thread.currentThread().getName());
            emitter.onNext(1);
            emitter.onComplete();
        })
        .subscribeOn(computationScheduler)
        .subscribe(new Observer<>() {
            @Override public void onNext(Integer item) {}
            @Override public void onError(Throwable t) { latch.countDown(); }
            @Override public void onComplete()         { latch.countDown(); }
        });

        assertTrue(latch.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        assertNotNull(sourceThread.get());
        assertTrue(sourceThread.get().startsWith("computation-thread-"),
                "Expected thread name starting with 'computation-thread-', got: " + sourceThread.get());
    }

    @Test
    void subscribeOn_SingleThreadScheduler_runsSourceOnSingleThread() throws InterruptedException {
        AtomicReference<String> sourceThread = new AtomicReference<>();
        CountDownLatch latch = new CountDownLatch(1);

        Observable.<Integer>create(emitter -> {
            sourceThread.set(Thread.currentThread().getName());
            emitter.onNext(1);
            emitter.onComplete();
        })
        .subscribeOn(singleScheduler)
        .subscribe(new Observer<>() {
            @Override public void onNext(Integer item) {}
            @Override public void onError(Throwable t) { latch.countDown(); }
            @Override public void onComplete()         { latch.countDown(); }
        });

        assertTrue(latch.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        assertEquals("single-thread", sourceThread.get());
    }

    @Test
    void observeOn_deliversItemsOnIOThread() throws InterruptedException {
        AsyncCollector<Integer> collector = new AsyncCollector<>(3);

        of(1, 2, 3)
                .observeOn(ioScheduler)
                .subscribe(collector);

        assertTrue(collector.await(), "Items not delivered in time");
        assertNotNull(collector.onNextThread.get());
        assertTrue(collector.onNextThread.get().startsWith("io-thread-"),
                "Expected io-thread, got: " + collector.onNextThread.get());
    }

    @Test
    void observeOn_deliversItemsOnSingleThread() throws InterruptedException {
        AsyncCollector<Integer> collector = new AsyncCollector<>(3);

        of(1, 2, 3)
                .observeOn(singleScheduler)
                .subscribe(collector);

        assertTrue(collector.await(), "Items not delivered in time");
        assertEquals("single-thread", collector.onNextThread.get());
    }

    @Test
    void observeOn_separatesSourceThreadFromObserverThread() throws InterruptedException {
        AtomicReference<String> sourceThread = new AtomicReference<>();
        AsyncCollector<Integer> collector = new AsyncCollector<>(1);

        Observable.<Integer>create(emitter -> {
            sourceThread.set(Thread.currentThread().getName());
            emitter.onNext(42);
            emitter.onComplete();
        })
        .subscribeOn(computationScheduler)
        .observeOn(ioScheduler)
        .subscribe(collector);

        assertTrue(collector.await(), "Items not delivered in time");
        assertNotNull(sourceThread.get());
        assertNotNull(collector.onNextThread.get());
        assertNotEquals(sourceThread.get(), collector.onNextThread.get(),
                "Source and observer must run on different threads");
    }

    @Test
    void subscribeOnAndObserveOn_itemsDeliveredWithCorrectThreads() throws InterruptedException {
        AsyncCollector<Integer> collector = new AsyncCollector<>(3);

        of(1, 2, 3)
                .subscribeOn(ioScheduler)
                .observeOn(singleScheduler)
                .subscribe(collector);

        assertTrue(collector.await(), "Items not delivered in time");
        assertEquals(List.of(1, 2, 3), collector.items);
        assertEquals("single-thread", collector.onNextThread.get());
    }

    @Test
    void singleThreadScheduler_executesTasksSequentially() throws InterruptedException {
        List<String> threadNames = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch latch = new CountDownLatch(5);

        for (int i = 0; i < 5; i++) {
            singleScheduler.execute(() -> {
                threadNames.add(Thread.currentThread().getName());
                latch.countDown();
            });
        }

        assertTrue(latch.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        assertTrue(threadNames.stream().allMatch(n -> n.equals("single-thread")),
                "All tasks must run on 'single-thread'");
    }

    @Test
    void ioThreadScheduler_canRunTasksConcurrently() throws InterruptedException {
        int taskCount = 4;
        Set<String> threadNames = ConcurrentHashMap.newKeySet();
        CountDownLatch startLatch = new CountDownLatch(taskCount);
        CountDownLatch doneLatch = new CountDownLatch(taskCount);

        for (int i = 0; i < taskCount; i++) {
            ioScheduler.execute(() -> {
                startLatch.countDown();
                try {
                    startLatch.await(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {}
                threadNames.add(Thread.currentThread().getName());
                doneLatch.countDown();
            });
        }

        assertTrue(doneLatch.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        assertTrue(threadNames.size() > 1,
                "IO scheduler should use multiple threads for concurrent tasks");
    }

    @Test
    void subscribeOn_errorPropagatedToObserver() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<Throwable> caught = new AtomicReference<>();

        Observable.<Integer>create(emitter ->
            emitter.onError(new RuntimeException("async error"))
        )
        .subscribeOn(ioScheduler)
        .subscribe(new Observer<>() {
            @Override public void onNext(Integer item) {}
            @Override public void onError(Throwable t) {
                caught.set(t);
                latch.countDown();
            }
            @Override public void onComplete() { latch.countDown(); }
        });

        assertTrue(latch.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        assertNotNull(caught.get());
        assertEquals("async error", caught.get().getMessage());
    }
}
