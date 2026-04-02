# Отчёт 

## 1. Описание компонентов

### 1.1 Интерфейс `Observer<T>`

Реализован интерфейс `Observer<T>` с методами:

- **`onNext(T item)`** — вызывается для каждого элемента потока
- **`onError(Throwable t)`** — вызывается при неустранимой ошибке; завершает поток
- **`onComplete()`** — вызывается при успешном завершении; завершает поток

После вызова `onError` или `onComplete` дальнейшие вызовы `onNext` не выполняются — это обеспечивает `ObservableEmitterImpl` через `AtomicBoolean disposed`.

### 1.2 Интерфейс `Disposable`

Позволяет отменить подписку:

```java
disposable.dispose();      // отменить — последующие события не доставляются
disposable.isDisposed();   // проверить состояние
```

`Observable.subscribe()` возвращает `Disposable`. Внутренний класс `ObservableEmitterImpl` реализует как `ObservableEmitter<T>`, так и `Disposable`, объединяя роль источника и дескриптора отмены.

### 1.3 Интерфейс `ObservableEmitter<T>`

Расширяет `Disposable`. Передаётся в лямбду `ObservableOnSubscribe` при подписке. Перед каждой операцией `onNext` источник должен проверять `isDisposed()`, чтобы прекратить генерацию при отмене подписки.

### 1.4 Класс `Observable<T>`

Содержит единственное поле — `ObservableOnSubscribe<T> source`. Все операторы реализованы как методы, возвращающие новый `Observable`.

#### Метод `subscribe(Observer<T> observer)`

1. Создаёт `ObservableEmitterImpl`, оборачивающий `observer`.
2. Вызывает `source.subscribe(emitter)`.
3. Если источник бросает исключение — перехватывает и вызывает `emitter.onError(e)`.
4. Возвращает `emitter` как `Disposable`.

#### Оператор `map(Function<T, R> mapper)`

Создаёт новый `Observable<R>`, подписывающийся на `this`. Для каждого `onNext(item)` применяет `mapper` и передаёт результат вниз. Исключения в `mapper` преобразуются в `onError`.



#### Оператор `filter(Predicate<T> predicate)`

Аналогично `map`, но элемент передаётся дальше только если `predicate.test(item) == true`. Исключения в предикате → `onError`.

#### Оператор `flatMap(Function<T, Observable<R>> mapper)`

Для каждого элемента источника:
1. Применяет `mapper`, получая внутренний `Observable<R>`.
2. Подписывается на внутренний `Observable`.
3. Каждый `onNext` внутреннего потока передаётся во внешний эмиттер.
4. `onComplete` внутреннего потока игнорируется — не завершает внешний поток.
5. Ошибки внутреннего потока завершают весь поток.

---

## 2. Schedulers

### 2.1 Интерфейс `Scheduler`

Единственный метод `execute(Runnable)` передаёт задачу в пул потоков реализации. Функциональный интерфейс позволяет использовать лямбды и делает реализации легко тестируемыми.

### 2.2 `IOThreadScheduler` — для I/O операций

| Характеристика | Значение |
|---|---|
| Аналог RxJava | `Schedulers.io()` |
| Реализация | `Executors.newCachedThreadPool()` |
| Особенности | Потоки создаются по требованию; простаивающие потоки переиспользуются; нет верхнего предела числа потоков |
| Применение | Сетевые запросы, чтение файлов, запросы к базе данных |

**Почему CachedThreadPool?**

I/O операции большую часть времени блокируются ожиданием. CachedThreadPool позволяет обрабатывать тысячи параллельных запросов, не ограничивая их число и не простаивая с лишними потоками в периоды простоя.

### 2.3 `ComputationScheduler` — для вычислений

| Характеристика | Значение |
|---|---|
| Аналог RxJava | `Schedulers.computation()` |
| Реализация | `Executors.newFixedThreadPool(N)`, N = число ядер CPU |
| Особенности | Число потоков = `Runtime.getRuntime().availableProcessors()` |
| Применение | Парсинг данных, математические вычисления, сортировка, трансформации |

**Почему FixedThreadPool с числом ядер?**

Для CPU-bound задач создание потоков сверх числа ядер вызывает накладные расходы на переключение контекста без прироста производительности. Фиксированный пул гарантирует полную утилизацию CPU без перегрузки.

### 2.4 `SingleThreadScheduler` — однопоточный

| Характеристика | Значение |
|---|---|
| Аналог RxJava | `Schedulers.single()` |
| Реализация | `Executors.newSingleThreadExecutor()` |
| Особенности | Все задачи выполняются последовательно в одном потоке |
| Применение | Симуляция UI-потока, упорядоченные побочные эффекты, тестирование |

**Почему SingleThreadExecutor?**

Гарантирует строгий порядок выполнения задач и исключает проблемы конкурентного доступа без синхронизации — упрощает отладку и предсказуемость.

### 2.5 Оператор `subscribeOn(Scheduler)`

Переносит **подписку** (вызов `source.subscribe(emitter)`) на указанный планировщик. Влияет на то, в каком потоке выполняется исходная логика генерации элементов.

Правило: `subscribeOn` размещают **ближе к источнику** (выше в цепочке). При нескольких вызовах `subscribeOn` приоритет имеет ближайший к источнику.

### 2.6 Оператор `observeOn(Scheduler)`

Переносит **доставку событий** (`onNext`, `onError`, `onComplete`) на указанный планировщик. Каждое событие оборачивается в задачу и передаётся в `scheduler.execute()`.

Правило: `observeOn` размещают **ближе к потребителю** (ниже в цепочке). Каждый вызов `observeOn` меняет планировщик для всего нижележащего потока.

## 3. Тестирование

Тесты разделены на три класса по функциональной области:

- **`ObservableTest`** — Жизненный цикл Observable, Disposable
- **`OperatorsTest`** — Операторы
- **`SchedulerTest`** — Schedulers, subscribeOn, observeOn

### 3.1 Сценарии тестирования `ObservableTest`

- Создание Observable через `create()` и получение элементов в правильном порядке.
- Вызов `onComplete` после доставки всех элементов.
- Пустой Observable вызывает `onComplete` немедленно.
- Ошибка в источнике передаётся в `onError`; после неё `onNext` не вызывается.
- Исключение в теле источника преобразуется в `onError`.
- После `onError` нельзя вызвать `onComplete`.
- `dispose()` останавливает доставку элементов.
- `isDisposed()` возвращает `false` до вызова `dispose()`.
- `isDisposed()` возвращает `true` после `onComplete`.
- Многократный вызов `dispose()` не бросает исключение.
- Передача `null` в `create()` → `NullPointerException`.
- Передача `null` в `subscribe()` → `NullPointerException`.

### 3.2 Сценарии тестирования `OperatorsTest`

**map:**
- Преобразование числовых значений.
- Смена типа (Integer → String).
- Пустой источник не вызывает маппер.
- Исключение в маппере → `onError`.
- Передача `null` в качестве маппера → `NullPointerException`.
- Цепочка двух `map`.

**filter:**
- Фильтрация чётных/нечётных чисел.
- Ни один элемент не проходит → пустой поток.
- Все элементы проходят фильтр.
- Исключение в предикате → `onError`.
- Передача `null` в качестве предиката → `NullPointerException`.

**map + filter:**
- Сначала `map`, затем `filter`.
- Сначала `filter`, затем `map`.

**flatMap:**
- Раскрытие каждого элемента в несколько элементов.
- Пустые внутренние Observable.
- По одному элементу — поведение как у `map`.
- Ошибка во внутреннем Observable.
- Исключение в маппере.
- Передача `null` в качестве маппера → `NullPointerException`.
- Цепочка `flatMap` + `map`.

### 3.3 Сценарии тестирования `SchedulerTest`

- `subscribeOn(IOThreadScheduler)` запускает источник в потоке с именем `io-thread-*`.
- `subscribeOn(ComputationScheduler)` запускает источник в потоке `computation-thread-*`.
- `subscribeOn(SingleThreadScheduler)` запускает источник в потоке `single-thread`.
- `observeOn(IOThreadScheduler)` доставляет `onNext` в потоке `io-thread-*`.
- `observeOn(SingleThreadScheduler)` доставляет `onNext` в потоке `single-thread`.
- `subscribeOn + observeOn` — источник и потребитель работают в разных потоках.
- Совместное использование `subscribeOn(io) + observeOn(single)` — все элементы доставляются в `single-thread`.
- `SingleThreadScheduler` — все задачи выполняются строго в одном потоке.
- `IOThreadScheduler` — задачи выполняются конкурентно в разных потоках.
- Ошибка через `subscribeOn` доставляется в `onError` наблюдателя.


## 4. Примеры использования библиотеки

### 4.1 Базовый пример

```java
Observable.create(emitter -> {
    emitter.onNext("Hello");
    emitter.onNext("World");
    emitter.onComplete();
}).subscribe(new Observer<String>() {
    public void onNext(String s)    { System.out.println(s); }
    public void onError(Throwable t) { t.printStackTrace(); }
    public void onComplete()         { System.out.println("Done"); }
});
// Вывод: Hello  World  Done
```

### 4.2 Цепочка операторов

```java
Observable.create(emitter -> {
    for (int i = 1; i <= 10; i++) emitter.onNext(i);
    emitter.onComplete();
})
.filter(x -> x % 2 == 0)
.map(x -> x * x)
.subscribe(new Observer<Integer>() {
    public void onNext(Integer item)  { System.out.println("Item: " + item); }
    public void onError(Throwable t)  { System.err.println("Error: " + t); }
    public void onComplete()          { System.out.println("Complete"); }
});
```

### 4.3 flatMap для вложенных потоков

```java
Observable.create(emitter -> {
    emitter.onNext("user1");
    emitter.onNext("user2");
    emitter.onComplete();
})
.flatMap(userId -> Observable.create(e -> {
    e.onNext("Order of " + userId + " #1");
    e.onNext("Order of " + userId + " #2");
    e.onComplete();
}))
.subscribe(new Observer<String>() {
    public void onNext(String order)  { System.out.println(order); }
    public void onError(Throwable t)  { t.printStackTrace(); }
    public void onComplete()          {}
});
// Вывод:
// Order of user1 #1
// Order of user1 #2
// Order of user2 #1
// Order of user2 #2
```


