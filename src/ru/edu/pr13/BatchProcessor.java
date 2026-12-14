package ru.edu.pr13;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

public class BatchProcessor {
    private static final int MIN_POOL_SIZE = 1;
    private static final int MAX_POOL_SIZE = 8;
    private static final int VARIANT_POOL_SIZE = 10;
    public static final int DEFAULT_POOL_SIZE = Math.min(VARIANT_POOL_SIZE, MAX_POOL_SIZE);

    private final DocumentProcessor processor;

    public BatchProcessor(DocumentProcessor processor) {
        if (processor == null) {
            throw new IllegalArgumentException("Обработчик обязателен");
        }
        this.processor = processor;
    }

    public BatchResult processAll(List<Document> docs, int poolSize) {
        if (poolSize < MIN_POOL_SIZE || poolSize > MAX_POOL_SIZE) {
            throw new IllegalArgumentException("Размер пула должен быть от 1 до 8");
        }
        List<Document> documents = validateDocuments(docs);
        BatchResult result = new BatchResult();
        List<Callable<ProcessingResult>> tasks = new ArrayList<>();
        for (Document document : documents) {
            tasks.add(() -> processor.process(document));
        }

        try (ExecutorService executor = Executors.newFixedThreadPool(poolSize)) {
            List<Future<ProcessingResult>> futures = executor.invokeAll(tasks);
            executor.shutdown();
            for (int i = 0; i < futures.size(); i++) {
                try {
                    futures.get(i).get();
                    result.registerSuccess();
                } catch (ExecutionException error) {
                    Throwable cause = error.getCause();
                    result.registerError(documents.get(i).id(), cause.toString());
                }
            }
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Обработка пакета прервана", error);
        }
        return result;
    }

    private List<Document> validateDocuments(List<Document> docs) {
        if (docs == null) {
            throw new IllegalArgumentException("Список документов обязателен");
        }
        List<Document> documents = new ArrayList<>(docs);
        Set<String> ids = new HashSet<>();
        for (Document document : documents) {
            if (document == null || document.id() == null || document.id().isBlank()) {
                throw new IllegalArgumentException("Каждый документ должен иметь id");
            }
            if (!ids.add(document.id())) {
                throw new IllegalArgumentException("Повторный id документа: " + document.id());
            }
        }
        return documents;
    }
}
