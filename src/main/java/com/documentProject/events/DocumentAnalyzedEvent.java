package com.documentProject.events;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record DocumentAnalyzedEvent(
        UUID documentId,
        int wordCount,
        String languageGuess,
        List<String> flags,
        String correlationId,
        Instant analyzedAt
) {}
