package com.documentProject.kafka;

import com.documentProject.events.DocumentAnalyzedEvent;
import com.documentProject.events.DocumentIngestedEvent;
import com.documentProject.service.DocumentAnalyzer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.time.Instant;

@Component
public class IngestedConsumer {

    /**
     * This KafkaTemplate publishes the "next step" event (DocumentAnalyzedEvent).
     * This models an event-driven pipeline: one topic triggers processing and emits a new event.
     */
    private final KafkaTemplate<String, DocumentAnalyzedEvent> analyzedTemplate;
    private final String analyzedTopic;

    /**
     * Stateless analyzer (pure function-style) used for demo processing.
     * In a real project, this could be a separate service, or call ML/NLP, etc.
     */
    private final DocumentAnalyzer analyzer = new DocumentAnalyzer();

    public IngestedConsumer(
            KafkaTemplate<String, DocumentAnalyzedEvent> analyzedTemplate,
            @Value("${app.topics.analyzed}") String analyzedTopic
    ) {
        this.analyzedTemplate = analyzedTemplate;
        this.analyzedTopic = analyzedTopic;
    }

    /**
     * KafkaListener binds this method to a topic.
     *
     * Fundamentals used:
     * - Consumer Group: groupId="docpulse-analyzer"
     *   If you run multiple instances of this service, Kafka will distribute partitions among them.
     * - Topic subscription: listens to doc.ingested
     */
    @KafkaListener(topics = "${app.topics.ingested}", groupId = "docpulse-analyzer")
    public void onIngested(DocumentIngestedEvent event) {
        // 1) Process the ingested document (simulate real work)
        var result = analyzer.analyze(event.content());

        // 2) Emit a new event representing the processing result
        var analyzed = new DocumentAnalyzedEvent(
                event.documentId(),
                result.wordCount(),
                result.languageGuess(),
                result.flags(),
                event.correlationId(), // correlation id helps trace across pipeline
                Instant.now()
        );

        // 3) Publish analyzed event to next topic (doc.analyzed)
        analyzedTemplate.send(analyzedTopic, analyzed.documentId().toString(), analyzed);
    }
}
