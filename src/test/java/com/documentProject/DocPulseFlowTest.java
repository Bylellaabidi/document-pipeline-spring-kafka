package com.documentProject;

import com.documentProject.events.DocumentIngestedEvent;
import com.documentProject.kafka.DocumentProducer;
import com.documentProject.store.DocumentStore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;

import java.time.Instant;
import java.util.UUID;

import static org.awaitility.Awaitility.await;
import static java.util.concurrent.TimeUnit.SECONDS;

@SpringBootTest(properties = {
        /**
         * Key trick:
         * Embedded Kafka exposes brokers in ${spring.embedded.kafka.brokers}.
         * This overrides bootstrap-servers so tests run without Docker/local Kafka.
         */
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "app.topics.ingested=doc.ingested",
        "app.topics.analyzed=doc.analyzed"
})
@EmbeddedKafka(partitions = 1, topics = { "doc.ingested", "doc.analyzed" })
class DocPulseFlowTest {

    @Autowired DocumentProducer producer;
    @Autowired DocumentStore store;

    @BeforeEach
    void clean() {
        store.clear();
    }

    @Test
    void ingested_should_end_up_analyzed() {
        UUID id = UUID.randomUUID();
        store.markIngested(id);

        producer.publish(new DocumentIngestedEvent(
                id,
                "web",
                "Hello. Contact: test@mail.com and link https://example.com",
                "corr-1",
                "idem-1",
                Instant.now()
        ));

        /**
         * Kafka processing is asynchronous.
         * Awaitility waits until consumer updates the store.
         */
        await().atMost(5, SECONDS).until(() -> store.getAnalysis(id).isPresent());
    }
}
