package com.documentProject.events;

import java.time.Instant;
import java.util.UUID;

public record DocumentIngestedEvent(
        UUID documentId,
        String source,
        String content,
        String correlationId,
        String idempotencyKey,
        Instant createdAt
) {}
