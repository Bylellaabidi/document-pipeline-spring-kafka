# DocumentPipeline (Spring Boot + Kafka) — DocPulse

DocPulse is a small event-driven pipeline demonstrating how to use Kafka with Spring Boot.
A REST API ingests text documents, then asynchronous consumers analyze the text and publish new events.


This project is designed for learning + interview demonstration:
- Producer and 2 consumers
- Multiple topics
- Consumer groups
- Key-based partitioning concept
- Async workflow + eventual consistency
- Embedded Kafka integration tests (no Docker required)

---

## Architecture (event pipeline)

**REST API**
`POST /api/docs/ingest`
→ produces event **doc.ingested**

**Consumer A: Analyzer**
`doc.ingested` → analyzes text (word count, language guess, flags)
→ produces event **doc.analyzed**

**Consumer B: Indexer / Read Model**
`doc.analyzed` → stores results into an in-memory store
→ REST queries read from the store

Topics:
- `doc.ingested`
- `doc.analyzed`

---

## Endpoints

### 1) Ingest a document (async)
`POST /api/docs/ingest`

Headers (optional but recommended):
- `Idempotency-Key`: allows safe retries
- `X-Correlation-Id`: trace a request across the pipeline

Body:
```json
{
  "source": "web",
  "content": "Hello from DocPulse with https://example.com and test@mail.com"
}
