package dev.aura.catalogprojector.db;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;

@Entity
@Table(name = "catalog_item")
public class CatalogItemEntity {
    @Id
    private String productId;

    private long stateVersion;

    private String stateJson;

    private Instant updatedAt;

    protected CatalogItemEntity() {}

    public CatalogItemEntity(String productId, long stateVersion, String stateJson, Instant updatedAt) {
        this.productId = productId;
        this.stateVersion = stateVersion;
        this.stateJson = stateJson;
        this.updatedAt = updatedAt;
    }

    public String getProductId() {
        return productId;
    }

    public long getStateVersion() {
        return stateVersion;
    }

    public void setStateVersion(long stateVersion) {
        this.stateVersion = stateVersion;
    }

    public String getStateJson() {
        return stateJson;
    }

    public void setStateJson(String stateJson) {
        this.stateJson = stateJson;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }

    public void setUpdatedAt(Instant updatedAt) {
        this.updatedAt = updatedAt;
    }
}

