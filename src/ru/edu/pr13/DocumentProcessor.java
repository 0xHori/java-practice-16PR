package ru.edu.pr13;

public class DocumentProcessor {
    private static final long DEFAULT_DELAY_MILLIS = 20;
    private final long delayMillis;

    public DocumentProcessor() {
        this(DEFAULT_DELAY_MILLIS);
    }

    public DocumentProcessor(long delayMillis) {
        if (delayMillis < 0) {
            throw new IllegalArgumentException("Задержка не может быть отрицательной");
        }
        this.delayMillis = delayMillis;
    }

    public ProcessingResult process(Document document) {
        if (document == null || document.id() == null || document.id().isBlank()) {
            throw new IllegalArgumentException("Идентификатор документа обязателен");
        }
        if (document.sizeKb() < 0) {
            throw new IllegalArgumentException("Размер документа не может быть отрицательным");
        }
        if (document.type() == null || document.type().isBlank()) {
            throw new IllegalArgumentException("Тип документа обязателен");
        }
        try {
            Thread.sleep(delayMillis);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Обработка документа прервана", error);
        }
        long checksum = (long) document.id().hashCode() * 31 + document.sizeKb();
        return new ProcessingResult(document.id(), checksum);
    }
}
