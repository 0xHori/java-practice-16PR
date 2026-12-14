package ru.edu.pr13;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.TreeMap;

public final class App {
    private static final List<Document> DEFAULT_DOCUMENTS = List.of(
            new Document("D1", 120, "PDF"),
            new Document("D2", 400, "DOCX"),
            new Document("D3", 50, "TXT"),
            new Document("D4", 800, "PDF"));

    private App() {
    }

    public static void main(String[] args) {
        try {
            int poolSize = BatchProcessor.DEFAULT_POOL_SIZE;
            List<Document> documents = DEFAULT_DOCUMENTS;
            if (args.length > 0) {
                poolSize = Integer.parseInt(args[0]);
            }
            if (args.length > 1) {
                documents = new ArrayList<>();
                for (int i = 1; i < args.length; i++) {
                    documents.add(parseDocument(args[i]));
                }
            }

            BatchProcessor batch = new BatchProcessor(new DocumentProcessor());
            BatchResult sequential = run(batch, documents, 1);
            BatchResult parallel = run(batch, documents, poolSize);
            if (sequential.successCount() != parallel.successCount()
                    || !sequential.errors().equals(parallel.errors())) {
                throw new IllegalStateException("Результаты двух режимов не совпали");
            }
            if (!parallel.errors().isEmpty()) {
                System.exit(1);
            }
        } catch (IllegalArgumentException | IllegalStateException error) {
            System.err.println(error.getMessage());
            System.err.println("Формат: App [poolSize] [id:sizeKb:type ...]");
            System.exit(1);
        }
    }

    private static Document parseDocument(String value) {
        String[] parts = value.split(":", -1);
        if (parts.length != 3) {
            throw new IllegalArgumentException("Формат документа — id:sizeKb:type");
        }
        return new Document(parts[0], Integer.parseInt(parts[1]), parts[2]);
    }

    private static BatchResult run(BatchProcessor batch, List<Document> documents, int poolSize) {
        long start = System.nanoTime();
        BatchResult result = batch.processAll(documents, poolSize);
        double elapsedMillis = (System.nanoTime() - start) / 1_000_000.0;
        System.out.printf(Locale.ROOT, "Пул %d, успешно %d, ошибок %d, время %.3f мс%n",
                poolSize, result.successCount(), result.errors().size(), elapsedMillis);
        new TreeMap<>(result.errors()).forEach((id, message) -> System.out.println(id + " — " + message));
        return result;
    }
}
