package ru.edu.pr13;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public final class SelfCheck {
    private static final Document VALID = new Document("D1", 120, "PDF");
    private static int passed;
    private static int failed;

    private SelfCheck() {
    }

    public static void main(String[] args) throws Exception {
        BatchProcessor batch = new BatchProcessor(new DocumentProcessor(0));
        List<Document> documents = List.of(VALID, new Document("D2", -1, "TXT"),
                new Document("D3", 0, "DOCX"));
        BatchResult one = batch.processAll(documents, 1);
        BatchResult eight = batch.processAll(documents, 8);
        check("Пул 1, ошибка не отменяет соседние задачи",
                one.successCount() == 2 && one.errors().size() == 1);
        check("Пул 8 даёт тот же результат",
                eight.successCount() == one.successCount() && eight.errors().equals(one.errors()));
        check("Ошибка содержит id и причину", one.errors().get("D2").contains("Размер"));
        check("Пустой список", batch.processAll(List.of(), 8).successCount() == 0
                && batch.processAll(List.of(), 8).errors().isEmpty());
        check("Размер документа 0 допустим",
                batch.processAll(List.of(new Document("Z", 0, "TXT")), 1).successCount() == 1);
        check("Тип документа не задан — ошибка отдельного документа",
                batch.processAll(List.of(new Document("T", 1, null)), 2).errors().containsKey("T"));

        checkInvalid("Пул 0", () -> batch.processAll(documents, 0));
        checkInvalid("Пул 9", () -> batch.processAll(documents, 9));
        checkInvalid("Пул 10 отклонён", () -> batch.processAll(documents, 10));
        checkInvalid("Список null", () -> batch.processAll(null, 1));
        checkInvalid("Документ null", () -> batch.processAll(Arrays.asList(VALID, null), 1));
        checkInvalid("ID null", () -> batch.processAll(List.of(new Document(null, 1, "TXT")), 1));
        checkInvalid("Пустой id", () -> batch.processAll(List.of(new Document(" ", 1, "TXT")), 1));
        checkInvalid("Повторный id", () -> batch.processAll(List.of(VALID, VALID), 1));
        checkInvalid("Обработчик null", () -> new BatchProcessor(null));
        checkInvalid("Отрицательная задержка", () -> new DocumentProcessor(-1));
        check("Пул варианта 1 ограничен восемью", BatchProcessor.DEFAULT_POOL_SIZE == 8);
        ProcessingResult processed = new DocumentProcessor(0).process(VALID);
        check("Контрольная сумма сохранена", processed.documentId().equals("D1")
                && processed.checksum() == (long) "D1".hashCode() * 31 + 120);
        check("Внешнее изменение копии ошибок безопасно", clearCopy(one));

        List<Document> many = new ArrayList<>();
        for (int i = 0; i < 60; i++) {
            many.add(new Document("M" + i, i % 3 == 0 ? -1 : i, "TXT"));
        }
        BatchResult first = batch.processAll(many, 1);
        boolean deterministic = first.successCount() == 40 && first.errors().size() == 20;
        for (int pool : List.of(2, 4, 8)) {
            BatchResult next = batch.processAll(many, pool);
            deterministic &= next.successCount() == first.successCount()
                    && next.errors().equals(first.errors());
        }
        check("Детерминированный итог при разных размерах пула", deterministic);
        checkBoundedPool();
        checkInterruption();
        checkConcurrentAggregates();

        System.out.printf("Итого: PASS = %d, FAIL = %d%n", passed, failed);
        if (failed > 0) {
            System.exit(1);
        }
    }

    private static boolean clearCopy(BatchResult result) {
        result.errors().clear();
        return result.errors().size() == 1;
    }

    private static void checkBoundedPool() throws Exception {
        CountDownLatch started = new CountDownLatch(4);
        CountDownLatch release = new CountDownLatch(1);
        Set<Thread> workers = ConcurrentHashMap.newKeySet();
        AtomicInteger calls = new AtomicInteger();
        DocumentProcessor processor = new DocumentProcessor(0) {
            @Override
            public ProcessingResult process(Document document) {
                workers.add(Thread.currentThread());
                calls.incrementAndGet();
                started.countDown();
                try {
                    release.await();
                } catch (InterruptedException error) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(error);
                }
                return super.process(document);
            }
        };
        List<Document> docs = new ArrayList<>();
        for (int i = 0; i < 12; i++) {
            docs.add(new Document("C" + i, 1, "TXT"));
        }
        try (ExecutorService caller = Executors.newSingleThreadExecutor()) {
            Future<BatchResult> future = caller.submit(() -> new BatchProcessor(processor).processAll(docs, 4));
            try {
                check("Четыре задачи работают одновременно", started.await(5, TimeUnit.SECONDS));
            } finally {
                release.countDown();
            }
            BatchResult result = future.get(5, TimeUnit.SECONDS);
            check("Пул ограничен четырьмя потоками", workers.size() == 4);
            check("Одна задача на документ", calls.get() == 12 && result.successCount() == 12);
        }
        boolean stopped = true;
        for (Thread worker : workers) {
            worker.join(1000);
            stopped &= !worker.isAlive();
        }
        check("Рабочие потоки завершены до выхода проверки", stopped);
    }

    private static void checkInterruption() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        AtomicReference<Thread> callingThread = new AtomicReference<>();
        AtomicBoolean workerCancelled = new AtomicBoolean();
        DocumentProcessor processor = new DocumentProcessor(0) {
            @Override
            public ProcessingResult process(Document document) {
                started.countDown();
                try {
                    new CountDownLatch(1).await();
                    return super.process(document);
                } catch (InterruptedException error) {
                    workerCancelled.set(true);
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(error);
                }
            }
        };
        try (ExecutorService caller = Executors.newSingleThreadExecutor()) {
            Future<Boolean> future = caller.submit(() -> {
                callingThread.set(Thread.currentThread());
                try {
                    new BatchProcessor(processor).processAll(List.of(VALID), 1);
                    return false;
                } catch (IllegalStateException expected) {
                    return Thread.currentThread().isInterrupted();
                } finally {
                    Thread.interrupted();
                }
            });
            try {
                check("Прерываемая задача запущена", started.await(5, TimeUnit.SECONDS));
            } finally {
                Thread thread = callingThread.get();
                if (thread != null) {
                    thread.interrupt();
                }
            }
            check("Флаг прерывания вызывающего потока восстановлен", future.get(5, TimeUnit.SECONDS));
            check("Рабочая задача отменена", workerCancelled.get());
        }
    }

    private static void checkConcurrentAggregates() throws Exception {
        BatchResult result = new BatchResult();
        List<Callable<Void>> tasks = new ArrayList<>();
        for (int i = 0; i < 1000; i++) {
            String id = "A" + i;
            tasks.add(() -> {
                result.registerSuccess();
                result.registerError(id, "test");
                return null;
            });
        }
        try (ExecutorService executor = Executors.newFixedThreadPool(8)) {
            for (Future<Void> future : executor.invokeAll(tasks)) {
                future.get();
            }
        }
        check("AtomicInteger не теряет 1000 обновлений", result.successCount() == 1000);
        check("ConcurrentHashMap сохраняет 1000 ошибок", result.errors().size() == 1000);
    }

    private static void checkInvalid(String name, Runnable action) {
        try {
            action.run();
            check(name, false);
        } catch (IllegalArgumentException expected) {
            check(name, true);
        }
    }

    private static void check(String name, boolean ok) {
        if (ok) {
            passed++;
        } else {
            failed++;
        }
        System.out.println((ok ? "PASS  " : "FAIL  ") + name);
    }
}
