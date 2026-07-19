package com.lab.inventory.config;

import com.lab.inventory.model.Inventory;
import com.lab.inventory.model.InventoryRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class DataLoader implements CommandLineRunner {

    private final InventoryRepository inventoryRepository;

    @Override
    public void run(String... args) {
        inventoryRepository.save(Inventory.builder().productId("SKU-001").availableQuantity(100).build());
        inventoryRepository.save(Inventory.builder().productId("SKU-002").availableQuantity(5).build());
        inventoryRepository.save(Inventory.builder().productId("SKU-003").availableQuantity(0).build());
    }
}
