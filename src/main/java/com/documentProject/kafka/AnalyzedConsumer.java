package com.documentProject.kafka;

import com.documentProject.events.DocumentAnalyzedEvent;
import com.documentProject.store.DocumentStore;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class AnalyzedConsumer {

    /**
     * DocumentStore is our "read model" (in-memory) so the REST API can show results.
     * In real systems, this is often a DB/Redis/Elastic index.
     */
    private final DocumentStore store;

    public AnalyzedConsumer(DocumentStore store) {
        this.store = store;
    }

    /**
     * Fundamentals used:
     * - Separate consumer group from the analyzer (docpulse-indexer)
     *   so this consumer receives the analyzed events independently.
     * - This is typical CQRS pattern: consumers build a queryable view.
     */
    @KafkaListener(topics = "${app.topics.analyzed}", groupId = "docpulse-indexer")
    public void onAnalyzed(DocumentAnalyzedEvent event) {
        store.saveAnalysis(event);
    }
}
