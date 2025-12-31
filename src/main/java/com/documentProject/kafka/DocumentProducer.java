package com.documentProject.kafka;

import com.documentProject.events.DocumentIngestedEvent;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class DocumentProducer {

    /**
     * KafkaTemplate is Spring’s high-level client to publish messages to Kafka.
     * - key: String (we use documentId)
     * - value: DocumentIngestedEvent (serialized as JSON)
     */
    private final KafkaTemplate<String, DocumentIngestedEvent> template;

    /**
     * Topic name is externalized to application.properties to avoid hardcoding.
     * This is good practice for portability across environments.
     */
    private final String ingestedTopic;

    public DocumentProducer(
            KafkaTemplate<String, DocumentIngestedEvent> template,
            @Value("${app.topics.ingested}") String ingestedTopic
    ) {
        this.template = template;
        this.ingestedTopic = ingestedTopic;
    }

    /**
     * Publish an event to Kafka.
     *
     * Fundamental used:
     * - Message Key: documentId ensures that all messages for the same document
     *   are routed to the same partition (ordering guarantee per key).
     */
    public void publish(DocumentIngestedEvent event) {
        template.send(ingestedTopic, event.documentId().toString(), event);
    }
}

