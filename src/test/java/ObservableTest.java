import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;

class ObservableTest {

    private static class CollectingObserver<T> implements Observer<T> {
        final List<T> items = new ArrayList<>();
        Throwable error = null;
        boolean completed = false;

        @Override
        public void onNext(T item) {
            items.add(item);
        }

        @Override
        public void onError(Throwable t) {
            error = t;
        }

        @Override
        public void onComplete() {
            completed = true;
        }
    }

    @Test
    void create_emitsItemsInOrder() {
        CollectingObserver<Integer> observer = new CollectingObserver<>();

        Observable.<Integer>create(emitter -> {
            emitter.onNext(1);
            emitter.onNext(2);
            emitter.onNext(3);
            emitter.onComplete();
        }).subscribe(observer);

        assertEquals(List.of(1, 2, 3), observer.items);
    }

    @Test
    void create_callsOnCompleteAfterAllItems() {
        CollectingObserver<String> observer = new CollectingObserver<>();

        Observable.<String>create(emitter -> {
            emitter.onNext("a");
            emitter.onComplete();
        }).subscribe(observer);

        assertTrue(observer.completed);
        assertEquals(List.of("a"), observer.items);
    }

    @Test
    void create_emptyObservable_callsOnCompleteImmediately() {
        CollectingObserver<Integer> observer = new CollectingObserver<>();

        Observable.<Integer>create(emitter -> emitter.onComplete())
                .subscribe(observer);

        assertTrue(observer.completed);
        assertTrue(observer.items.isEmpty());
    }

    @Test
    void create_propagatesOnError() {
        CollectingObserver<Integer> observer = new CollectingObserver<>();
        RuntimeException expected = new RuntimeException("boom");

        Observable.<Integer>create(emitter -> {
            emitter.onNext(1);
            emitter.onError(expected);
            emitter.onNext(2);
        }).subscribe(observer);

        assertEquals(List.of(1), observer.items);
        assertSame(expected, observer.error);
        assertFalse(observer.completed);
    }

    @Test
    void create_exceptionThrownInSource_isForwardedAsOnError() {
        CollectingObserver<Integer> observer = new CollectingObserver<>();

        Observable.<Integer>create(emitter -> {
            throw new IllegalStateException("source exploded");
        }).subscribe(observer);

        assertNotNull(observer.error);
        assertInstanceOf(IllegalStateException.class, observer.error);
    }

    @Test
    void onError_noFurtherOnCompleteAfterError() {
        CollectingObserver<Integer> observer = new CollectingObserver<>();

        Observable.<Integer>create(emitter -> {
            emitter.onError(new RuntimeException());
            emitter.onComplete();
        }).subscribe(observer);

        assertFalse(observer.completed);
        assertNotNull(observer.error);
    }

    @Test
    void dispose_stopsItemDelivery() {
        CollectingObserver<Integer> observer = new CollectingObserver<>();

        Observable.<Integer>create(emitter -> {
            emitter.onNext(1);
            emitter.dispose();
            emitter.onNext(2);
            emitter.onNext(3);
        }).subscribe(observer);

        assertEquals(List.of(1), observer.items,
                "Only the item emitted before dispose() should be received");
        assertFalse(observer.completed,
                "onComplete must not be called after dispose()");
    }

    @Test
    void isDisposed_returnsFalseBeforeDispose() {
        AtomicBoolean[] disposedDuring = {new AtomicBoolean(true)};

        Observable.<Integer>create(emitter -> {
            disposedDuring[0].set(emitter.isDisposed());
            emitter.onComplete();
        }).subscribe(new CollectingObserver<>());

        assertFalse(disposedDuring[0].get());
    }

    @Test
    void isDisposed_returnsTrueAfterOnComplete() {
        Disposable d = Observable.<Integer>create(emitter -> emitter.onComplete())
                .subscribe(new CollectingObserver<>());

        assertTrue(d.isDisposed());
    }

    @Test
    void dispose_canBeCalledMultipleTimes_withoutException() {
        Disposable d = Observable.<Integer>create(emitter -> emitter.onNext(1))
                .subscribe(new CollectingObserver<>());

        assertDoesNotThrow(() -> {
            d.dispose();
            d.dispose();
            d.dispose();
        });
    }

    @Test
    void create_nullSource_throwsNullPointerException() {
        assertThrows(NullPointerException.class, () -> Observable.create(null));
    }

    @Test
    void subscribe_nullObserver_throwsNullPointerException() {
        Observable<Integer> obs = Observable.create(emitter -> {
        });
        assertThrows(NullPointerException.class, () -> obs.subscribe(null));
    }
}
