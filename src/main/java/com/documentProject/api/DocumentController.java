package com.documentProject.api;

import com.documentProject.events.DocumentIngestedEvent;
import com.documentProject.kafka.DocumentProducer;
import com.documentProject.store.DocumentStore;
import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.UUID;

@RestController
@RequestMapping("/api/docs")
public class DocumentController {

    private final DocumentProducer producer;
    private final DocumentStore store;

    public DocumentController(DocumentProducer producer, DocumentStore store) {
        this.producer = producer;
        this.store = store;
    }

    /**
     * Ingest a new document.
     *
     * Fundamentals used:
     * - Async processing: HTTP request returns quickly (202 Accepted),
     *   analysis happens asynchronously via Kafka consumers.
     * - Idempotency-Key: supports safe client retries to avoid double processing (concept demonstration).
     * - Correlation-Id: trace request across topics/services (log tracing concept).
     */
    @PostMapping("/ingest")
    public ResponseEntity<DocumentIngestedEvent> ingest(
            @RequestHeader(name = "Idempotency-Key", required = false) String idempotencyKey,
            @RequestHeader(name = "X-Correlation-Id", required = false) String correlationId,
            @Valid @RequestBody IngestDocumentRequest req
    ) {
        UUID id = UUID.randomUUID();

        // If client doesn't send these headers, generate them.
        String idem = (idempotencyKey == null || idempotencyKey.isBlank())
                ? UUID.randomUUID().toString()
                : idempotencyKey;

        String corr = (correlationId == null || correlationId.isBlank())
                ? UUID.randomUUID().toString()
                : correlationId;

        var event = new DocumentIngestedEvent(
                id,
                req.source(),
                req.content(),
                corr,
                idem,
                Instant.now()
        );

        // Update the query view immediately to show progress.
        store.markIngested(id);

        // Publish event to Kafka (doc.ingested)
        producer.publish(event);

        // Return 202 because processing is asynchronous.
        return ResponseEntity.accepted().body(event);
    }

    /**
     * Query current status (INGESTED or ANALYZED).
     * This demonstrates "eventual consistency": status changes after consumers process events.
     */
    @GetMapping("/{id}/status")
    public ResponseEntity<?> status(@PathVariable UUID id) {
        return store.getStatus(id)
                .<ResponseEntity<?>>map(ResponseEntity::ok)
                .orElseGet(() -> ResponseEntity.notFound().build());
    }

    /**
     * Get analysis result when ready.
     * Returns 409 if analysis is not available yet.
     */
    @GetMapping("/{id}/analysis")
    public ResponseEntity<?> analysis(@PathVariable UUID id) {
        return store.getAnalysis(id)
                .<ResponseEntity<?>>map(ResponseEntity::ok)
                .orElseGet(() -> ResponseEntity.status(409).body("Not analyzed yet"));
    }
}
