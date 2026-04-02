import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class OperatorsTest {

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
    void map_transformsEachItem() {
        CollectingObserver<Integer> observer = new CollectingObserver<>();

        of(1, 2, 3)
                .map(x -> x * 10)
                .subscribe(observer);

        assertEquals(List.of(10, 20, 30), observer.items);
        assertTrue(observer.completed);
    }

    @Test
    void map_changesToDifferentType() {
        CollectingObserver<String> observer = new CollectingObserver<>();

        of(1, 2, 3)
                .map(Object::toString)
                .subscribe(observer);

        assertEquals(List.of("1", "2", "3"), observer.items);
    }

    @Test
    void map_emptySource_producesNoItems() {
        CollectingObserver<Integer> observer = new CollectingObserver<>();

        Observable.<Integer>create(e -> e.onComplete())
                .map(x -> x * 2)
                .subscribe(observer);

        assertTrue(observer.items.isEmpty());
        assertTrue(observer.completed);
    }

    @Test
    void map_exceptionInMapper_forwardsToOnError() {
        CollectingObserver<Integer> observer = new CollectingObserver<>();

        of(1, 2, 3)
                .map(x -> {
                    if (x == 2) throw new RuntimeException("bad value");
                    return x;
                })
                .subscribe(observer);

        assertEquals(List.of(1), observer.items);
        assertNotNull(observer.error);
        assertInstanceOf(RuntimeException.class, observer.error);
    }

    @Test
    void map_nullMapper_throwsNullPointerException() {
        assertThrows(NullPointerException.class, () -> of(1).map(null));
    }

    @Test
    void map_chainingTwoMaps() {
        CollectingObserver<Integer> observer = new CollectingObserver<>();

        of(1, 2, 3)
                .map(x -> x + 1)
                .map(x -> x * 2)
                .subscribe(observer);

        assertEquals(List.of(4, 6, 8), observer.items);
    }

    @Test
    void filter_keepsMatchingItems() {
        CollectingObserver<Integer> observer = new CollectingObserver<>();

        of(1, 2, 3, 4, 5)
                .filter(x -> x % 2 == 0)
                .subscribe(observer);

        assertEquals(List.of(2, 4), observer.items);
        assertTrue(observer.completed);
    }

    @Test
    void filter_nothingMatches_producesEmptyStream() {
        CollectingObserver<Integer> observer = new CollectingObserver<>();

        of(1, 3, 5)
                .filter(x -> x % 2 == 0)
                .subscribe(observer);

        assertTrue(observer.items.isEmpty());
        assertTrue(observer.completed);
    }

    @Test
    void filter_allMatch_passesAllItems() {
        CollectingObserver<Integer> observer = new CollectingObserver<>();

        of(2, 4, 6)
                .filter(x -> x % 2 == 0)
                .subscribe(observer);

        assertEquals(List.of(2, 4, 6), observer.items);
    }

    @Test
    void filter_exceptionInPredicate_forwardsToOnError() {
        CollectingObserver<Integer> observer = new CollectingObserver<>();

        of(1, 2, 3)
                .filter(x -> {
                    if (x == 2) throw new IllegalArgumentException("predicate failure");
                    return true;
                })
                .subscribe(observer);

        assertEquals(List.of(1), observer.items);
        assertNotNull(observer.error);
    }

    @Test
    void filter_nullPredicate_throwsNullPointerException() {
        assertThrows(NullPointerException.class, () -> of(1).filter(null));
    }

    @Test
    void mapThenFilter_transformsAndFilters() {
        CollectingObserver<Integer> observer = new CollectingObserver<>();

        of(1, 2, 3, 4, 5)
                .map(x -> x * 2)
                .filter(x -> x > 5)
                .subscribe(observer);

        assertEquals(List.of(6, 8, 10), observer.items);
    }

    @Test
    void filterThenMap_filtersFirstThenTransforms() {
        CollectingObserver<String> observer = new CollectingObserver<>();

        of(1, 2, 3, 4)
                .filter(x -> x % 2 != 0)
                .map(x -> "num:" + x)
                .subscribe(observer);

        assertEquals(List.of("num:1", "num:3"), observer.items);
    }

    @Test
    void flatMap_expandsEachItemIntoMultipleItems() {
        CollectingObserver<Integer> observer = new CollectingObserver<>();

        of(1, 2, 3)
                .flatMap(x -> of(x, x * 10))
                .subscribe(observer);

        assertEquals(List.of(1, 10, 2, 20, 3, 30), observer.items);
        assertTrue(observer.completed);
    }

    @Test
    void flatMap_emptyInnerObservable_producesNoItems() {
        CollectingObserver<Integer> observer = new CollectingObserver<>();

        of(1, 2, 3)
                .<Integer>flatMap(x -> Observable.create(e -> e.onComplete()))
                .subscribe(observer);

        assertTrue(observer.items.isEmpty());
        assertTrue(observer.completed);
    }

    @Test
    void flatMap_singleItemInner_behavesLikeMap() {
        CollectingObserver<Integer> observer = new CollectingObserver<>();

        of(1, 2, 3)
                .flatMap(x -> of(x * 2))
                .subscribe(observer);

        assertEquals(List.of(2, 4, 6), observer.items);
    }

    @Test
    void flatMap_innerErrorPropagatedDownstream() {
        CollectingObserver<Integer> observer = new CollectingObserver<>();

        of(1, 2, 3)
                .flatMap(x -> {
                    if (x == 2) {
                        return Observable.<Integer>create(
                                e -> e.onError(new RuntimeException("inner error")));
                    }
                    return of(x);
                })
                .subscribe(observer);

        assertNotNull(observer.error);
        assertEquals("inner error", observer.error.getMessage());
    }

    @Test
    void flatMap_exceptionInMapper_forwardsToOnError() {
        CollectingObserver<Integer> observer = new CollectingObserver<>();

        of(1, 2, 3)
                .flatMap(x -> {
                    if (x == 2) throw new RuntimeException("mapper threw");
                    return of(x);
                })
                .subscribe(observer);

        assertNotNull(observer.error);
        assertEquals("mapper threw", observer.error.getMessage());
    }

    @Test
    void flatMap_nullMapper_throwsNullPointerException() {
        assertThrows(NullPointerException.class, () -> of(1).flatMap(null));
    }

    @Test
    void flatMap_chainedWithMap() {
        CollectingObserver<String> observer = new CollectingObserver<>();

        of(1, 2)
                .flatMap(x -> of(x, x + 10))
                .map(x -> "v" + x)
                .subscribe(observer);

        assertEquals(List.of("v1", "v11", "v2", "v12"), observer.items);
    }
}
