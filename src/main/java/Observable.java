import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.Predicate;

public class Observable<T> {

    private final ObservableOnSubscribe<T> source;

    private Observable(ObservableOnSubscribe<T> source) {
        this.source = source;
    }

    public static <T> Observable<T> create(ObservableOnSubscribe<T> source) {
        if (source == null) throw new NullPointerException("source must not be null");
        return new Observable<>(source);
    }

    public Disposable subscribe(Observer<T> observer) {
        if (observer == null) throw new NullPointerException("observer must not be null");
        ObservableEmitterImpl<T> emitter = new ObservableEmitterImpl<>(observer);
        try {
            source.subscribe(emitter);
        } catch (Exception e) {
            if (!emitter.isDisposed()) {
                emitter.onError(e);
            }
        }
        return emitter;
    }

    public <R> Observable<R> map(Function<T, R> mapper) {
        if (mapper == null) throw new NullPointerException("mapper must not be null");
        return Observable.create(emitter ->
            subscribe(new Observer<T>() {
                @Override
                public void onNext(T item) {
                    if (emitter.isDisposed()) return;
                    try {
                        emitter.onNext(mapper.apply(item));
                    } catch (Exception e) {
                        emitter.onError(e);
                    }
                }

                @Override
                public void onError(Throwable t) {
                    emitter.onError(t);
                }

                @Override
                public void onComplete() {
                    emitter.onComplete();
                }
            })
        );
    }

    public Observable<T> filter(Predicate<T> predicate) {
        if (predicate == null) throw new NullPointerException("predicate must not be null");
        return Observable.create(emitter ->
            subscribe(new Observer<T>() {
                @Override
                public void onNext(T item) {
                    if (emitter.isDisposed()) return;
                    try {
                        if (predicate.test(item)) {
                            emitter.onNext(item);
                        }
                    } catch (Exception e) {
                        emitter.onError(e);
                    }
                }

                @Override
                public void onError(Throwable t) {
                    emitter.onError(t);
                }

                @Override
                public void onComplete() {
                    emitter.onComplete();
                }
            })
        );
    }

    public <R> Observable<R> flatMap(Function<T, Observable<R>> mapper) {
        if (mapper == null) throw new NullPointerException("mapper must not be null");
        return Observable.create(emitter ->
            subscribe(new Observer<T>() {
                @Override
                public void onNext(T item) {
                    if (emitter.isDisposed()) return;
                    try {
                        Observable<R> inner = mapper.apply(item);
                        inner.subscribe(new Observer<R>() {
                            @Override
                            public void onNext(R innerItem) {
                                if (!emitter.isDisposed()) {
                                    emitter.onNext(innerItem);
                                }
                            }

                            @Override
                            public void onError(Throwable t) {
                                emitter.onError(t);
                            }

                            @Override
                            public void onComplete() {
                            }
                        });
                    } catch (Exception e) {
                        emitter.onError(e);
                    }
                }

                @Override
                public void onError(Throwable t) {
                    emitter.onError(t);
                }

                @Override
                public void onComplete() {
                    emitter.onComplete();
                }
            })
        );
    }

    public Observable<T> subscribeOn(Scheduler scheduler) {
        if (scheduler == null) throw new NullPointerException("scheduler must not be null");
        return Observable.create(emitter ->
            scheduler.execute(() -> {
                if (emitter.isDisposed()) return;
                subscribe(new Observer<T>() {
                    @Override
                    public void onNext(T item) {
                        if (!emitter.isDisposed()) {
                            emitter.onNext(item);
                        }
                    }

                    @Override
                    public void onError(Throwable t) {
                        emitter.onError(t);
                    }

                    @Override
                    public void onComplete() {
                        emitter.onComplete();
                    }
                });
            })
        );
    }

    public Observable<T> observeOn(Scheduler scheduler) {
        if (scheduler == null) throw new NullPointerException("scheduler must not be null");
        return Observable.create(emitter ->
            subscribe(new Observer<T>() {
                @Override
                public void onNext(T item) {
                    scheduler.execute(() -> {
                        if (!emitter.isDisposed()) {
                            emitter.onNext(item);
                        }
                    });
                }

                @Override
                public void onError(Throwable t) {
                    scheduler.execute(() -> emitter.onError(t));
                }

                @Override
                public void onComplete() {
                    scheduler.execute(() -> emitter.onComplete());
                }
            })
        );
    }

    private static final class ObservableEmitterImpl<T> implements ObservableEmitter<T> {

        private final Observer<T> downstream;
        private final AtomicBoolean disposed = new AtomicBoolean(false);
        private volatile Disposable upstream;

        ObservableEmitterImpl(Observer<T> downstream) {
            this.downstream = downstream;
        }

        @Override
        public void onNext(T item) {
            if (!disposed.get()) {
                downstream.onNext(item);
            }
        }

        @Override
        public void onError(Throwable t) {
            if (disposed.compareAndSet(false, true)) {
                downstream.onError(t);
            }
        }

        @Override
        public void onComplete() {
            if (disposed.compareAndSet(false, true)) {
                downstream.onComplete();
            }
        }

        @Override
        public void dispose() {
            disposed.set(true);
            Disposable up = upstream;
            if (up != null) {
                up.dispose();
            }
        }

        @Override
        public boolean isDisposed() {
            return disposed.get();
        }

        @Override
        public void setDisposable(Disposable disposable) {
            this.upstream = disposable;
        }
    }
}
