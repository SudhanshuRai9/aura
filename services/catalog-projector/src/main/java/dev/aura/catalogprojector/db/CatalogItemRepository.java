package dev.aura.catalogprojector.db;

import org.springframework.data.jpa.repository.JpaRepository;

public interface CatalogItemRepository extends JpaRepository<CatalogItemEntity, String> {
}

