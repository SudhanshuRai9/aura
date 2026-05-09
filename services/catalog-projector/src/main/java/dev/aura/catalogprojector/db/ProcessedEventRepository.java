package dev.aura.catalogprojector.db;

import org.springframework.data.jpa.repository.JpaRepository;

public interface ProcessedEventRepository extends JpaRepository<ProcessedEventEntity, ProcessedEventEntity.Key> {
    boolean existsByConsumerNameAndEventId(String consumerName, String eventId);
}

