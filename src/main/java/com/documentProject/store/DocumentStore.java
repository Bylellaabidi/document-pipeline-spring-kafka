package com.documentProject.store;

import com.documentProject.events.DocumentAnalyzedEvent;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class DocumentStore {

    public enum Status { INGESTED, ANALYZED }

    private final Map<UUID, Status> status = new ConcurrentHashMap<>();
    private final Map<UUID, DocumentAnalyzedEvent> analysis = new ConcurrentHashMap<>();

    public void markIngested(UUID id) {
        status.put(id, Status.INGESTED);
    }

    public void saveAnalysis(DocumentAnalyzedEvent e) {
        status.put(e.documentId(), Status.ANALYZED);
        analysis.put(e.documentId(), e);
    }

    public Optional<Status> getStatus(UUID id) {
        return Optional.ofNullable(status.get(id));
    }

    public Optional<DocumentAnalyzedEvent> getAnalysis(UUID id) {
        return Optional.ofNullable(analysis.get(id));
    }

    public void clear() {
        status.clear();
        analysis.clear();
    }
}
