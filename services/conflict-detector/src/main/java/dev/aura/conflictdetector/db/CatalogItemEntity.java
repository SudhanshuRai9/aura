package dev.aura.conflictdetector.db;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "catalog_item")
public class CatalogItemEntity {
    @Id
    private String productId;

    private long stateVersion;

    protected CatalogItemEntity() {}

    public String getProductId() {
        return productId;
    }

    public long getStateVersion() {
        return stateVersion;
    }
}

