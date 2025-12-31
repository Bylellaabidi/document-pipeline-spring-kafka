package com.documentProject.service;

import java.util.ArrayList;
import java.util.List;

public class DocumentAnalyzer {

    public AnalysisResult analyze(String content) {
        String trimmed = content == null ? "" : content.trim();
        int wordCount = trimmed.isEmpty() ? 0 : trimmed.split("\\s+").length;

        String language = guessLanguage(trimmed);

        List<String> flags = new ArrayList<>();
        if (trimmed.matches("(?s).*\\b[\\w.%+-]+@[\\w.-]+\\.[A-Za-z]{2,}\\b.*")) flags.add("HAS_EMAIL");
        if (trimmed.matches("(?s).*(https?://\\S+).*")) flags.add("HAS_URL");
        if (trimmed.length() > 2000) flags.add("VERY_LONG_TEXT");

        return new AnalysisResult(wordCount, language, flags);
    }

    private String guessLanguage(String content) {
        String lower = content.toLowerCase();
        if (lower.contains(" le ") || lower.contains(" la ") || lower.contains(" des ")) return "fr";
        if (lower.contains(" the ") || lower.contains(" and ") || lower.contains(" with ")) return "en";
        return "unknown";
    }

    public record AnalysisResult(int wordCount, String languageGuess, List<String> flags) {}
}
