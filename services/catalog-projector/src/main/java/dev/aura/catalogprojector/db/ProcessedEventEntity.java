package dev.aura.catalogprojector.db;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.IdClass;
import jakarta.persistence.Table;
import java.io.Serializable;
import java.time.Instant;
import java.util.Objects;

@Entity
@Table(name = "processed_event")
@IdClass(ProcessedEventEntity.Key.class)
public class ProcessedEventEntity {
    @Id
    private String consumerName;

    @Id
    private String eventId;

    private Instant processedAt;

    protected ProcessedEventEntity() {}

    public ProcessedEventEntity(String consumerName, String eventId, Instant processedAt) {
        this.consumerName = consumerName;
        this.eventId = eventId;
        this.processedAt = processedAt;
    }

    public static final class Key implements Serializable {
        public String consumerName;
        public String eventId;

        public Key() {}

        public Key(String consumerName, String eventId) {
            this.consumerName = consumerName;
            this.eventId = eventId;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (!(o instanceof Key key)) return false;
            return Objects.equals(consumerName, key.consumerName) && Objects.equals(eventId, key.eventId);
        }

        @Override
        public int hashCode() {
            return Objects.hash(consumerName, eventId);
        }
    }
}

