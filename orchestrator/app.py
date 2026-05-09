import json
import os
import time
import uuid
from datetime import datetime, timezone

import requests
from kafka import KafkaConsumer, KafkaProducer


KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:19092")
MEDIATOR_URL = os.getenv("MEDIATOR_URL", "http://localhost:8085/judge")

TOPIC_CONFLICT = "catalog.conflict.v1"
TOPIC_ARG_REQUEST = "catalog.argument.request.v1"
TOPIC_ARG_BID = "catalog.argument.bid.v1"


def now_iso():
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def make_envelope(event_type: str, entity_id: str, source: str, correlation_id: str, causation_id: str | None, payload: dict):
    return {
        "eventId": str(uuid.uuid4()),
        "eventType": event_type,
        "schemaVersion": 1,
        "occurredAt": now_iso(),
        "entityType": "CATALOG_ITEM",
        "entityId": entity_id,
        "sourceService": source,
        "correlationId": correlation_id,
        "causationId": causation_id,
        "payload": payload,
    }


def main():
    print(f"[orchestrator] kafka={KAFKA_BOOTSTRAP} mediator={MEDIATOR_URL}")

    consumer_conflict = KafkaConsumer(
        TOPIC_CONFLICT,
        bootstrap_servers=[KAFKA_BOOTSTRAP],
        group_id="langgraph-orchestrator",
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        key_deserializer=lambda m: m.decode("utf-8") if m else None,
    )

    consumer_bids = KafkaConsumer(
        TOPIC_ARG_BID,
        bootstrap_servers=[KAFKA_BOOTSTRAP],
        group_id="langgraph-orchestrator-bids",
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        key_deserializer=lambda m: m.decode("utf-8") if m else None,
    )

    producer = KafkaProducer(
        bootstrap_servers=[KAFKA_BOOTSTRAP],
        key_serializer=lambda m: m.encode("utf-8"),
        value_serializer=lambda m: json.dumps(m).encode("utf-8"),
        acks="all",
    )

    for msg in consumer_conflict:
        env = msg.value
        entity_id = env.get("entityId")
        payload = env.get("payload") or {}
        conflict_id = str(payload.get("conflictId"))
        candidate_ids = payload.get("candidateDesiredEventIds") or []
        correlation_id = env.get("correlationId") or str(uuid.uuid4())

        if not entity_id or not conflict_id:
            continue

        print(f"[orchestrator] conflict {conflict_id} entity={entity_id} candidates={candidate_ids}")

        req_payload = {
            "conflictId": conflict_id,
            "requestedAgentIds": ["profit-agent", "cx-agent", "ops-agent", "compliance-agent"],
            "question": "Resolve conflicting desired updates with minimal risk and good business outcomes.",
            "contextRefs": [],
        }
        req_env = make_envelope(
            event_type="CatalogArgumentRequestV1",
            entity_id=entity_id,
            source="langgraph-orchestrator",
            correlation_id=correlation_id,
            causation_id=env.get("eventId"),
            payload=req_payload,
        )
        producer.send(TOPIC_ARG_REQUEST, key=entity_id, value=req_env)
        producer.flush()

        bids = []
        deadline = time.time() + 12.0
        while time.time() < deadline and len(bids) < 4:
            polled = consumer_bids.poll(timeout_ms=500)
            if not polled:
                continue
            for _tp, records in polled.items():
                for r in records:
                    bid_env = r.value
                    bid_payload = bid_env.get("payload") or {}
                    if str(bid_payload.get("conflictId")) != conflict_id:
                        continue
                    bids.append(
                        {
                            "agentId": str(bid_payload.get("agentId")),
                            "recommendedPatch": bid_payload.get("recommendedPatch"),
                            "utilityScores": bid_payload.get("utilityScores") or {},
                            "confidence": float(bid_payload.get("confidence") or 0.0),
                            "rationale": str(bid_payload.get("rationale") or ""),
                        }
                    )

        judge_req = {
            "conflictId": conflict_id,
            "entityId": entity_id,
            "correlationId": correlation_id,
            "candidateDesiredEventIds": candidate_ids,
            "bids": bids,
        }

        try:
            resp = requests.post(MEDIATOR_URL, json=judge_req, timeout=30)
            resp.raise_for_status()
            result = resp.json()
            print(f"[orchestrator] decided conflict={conflict_id} explanation={result.get('explanation')}")
        except Exception as e:
            print(f"[orchestrator] judge failed conflict={conflict_id}: {e}")


if __name__ == "__main__":
    main()

