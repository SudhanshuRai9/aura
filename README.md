# Aura — Autonomous Policy Conflict Mediator (Local Demo)

This repo contains a local-first, event-sourced demo of **multi-agent conflict resolution** over a shared catalog state.

## What’s included (v1)
- **Redpanda (Kafka API)** as the immutable event log and coordination layer
- **PostgreSQL** for materialized catalog state + decision/audit records
- **Redis** for short-lived orchestration context
- **Zipkin** for distributed tracing (Micrometer/Brave)
- **Ollama** for local LLM inference
- **Spring Boot** services:
  - Producers: `pricing-service`, `inventory-service`, `shipping-service`
  - Processing: `conflict-detector`, `mediator-service`, `catalog-projector`
  - Proposing agents: `agent-profit`, `agent-cx`, `agent-ops`, `agent-compliance`
- **LangGraph orchestrator** (Python) that runs the negotiation loop via Kafka topics

## Quickstart
1) Start infra:
   - `cd infra && docker compose up -d`
2) Start the app stack (no local Maven/Gradle required):
   - `cd infra && docker compose -f docker-compose.yml -f docker-compose.app.yml up -d --build`
3) Pull models (first time, inside the Ollama container):
   - `docker exec -it aura-ollama ollama pull phi3:mini`
   - `docker exec -it aura-ollama ollama pull llama3:8b`
4) Trigger a demo conflict:
   - `curl -X POST localhost:8081/demo/propose?productId=SKU-1`
   - `curl -X POST localhost:8082/demo/propose?productId=SKU-1`

## Observability
- Zipkin: `http://localhost:9411`
- Redpanda Console: `http://localhost:8080`

## Notes
- Proposing agents use **`phi3:mini`**; the mediator judge uses **`llama3:8b`**.
- Kafka listener `concurrency=1` by default to avoid overloading Ollama.
