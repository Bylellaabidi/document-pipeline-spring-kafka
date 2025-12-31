package com.documentProject.api;

import jakarta.validation.constraints.NotBlank;

public record IngestDocumentRequest(
        @NotBlank String source,
        @NotBlank String content
) {}
