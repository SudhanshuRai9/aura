package dev.aura.catalogprojector.db;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Lob;
import jakarta.persistence.Table;
import java.time.Instant;

@Entity
@Table(name = "decision_record")
public class DecisionRecordEntity {
    @Id
    private String conflictId;

    @Lob
    private String inputsJson;

    @Lob
    private String bidsJson;

    @Lob
    private String resolutionJson;

    private Instant decidedAt;

    private long latencyMs;

    protected DecisionRecordEntity() {}

    public DecisionRecordEntity(String conflictId, String inputsJson, String bidsJson, String resolutionJson, Instant decidedAt, long latencyMs) {
        this.conflictId = conflictId;
        this.inputsJson = inputsJson;
        this.bidsJson = bidsJson;
        this.resolutionJson = resolutionJson;
        this.decidedAt = decidedAt;
        this.latencyMs = latencyMs;
    }

    public String getConflictId() {
        return conflictId;
    }
}

