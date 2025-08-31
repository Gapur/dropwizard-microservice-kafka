package com.example.resources;

import com.example.core.InventoryItem;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.MediaType;
import java.util.Map;

@Path("/inventory")
@Produces(MediaType.APPLICATION_JSON)
public class InventoryResource {
    private final Map<String, InventoryItem> inventoryStore;

    public InventoryResource(Map<String, InventoryItem> inventoryStore) {
        this.inventoryStore = inventoryStore;
    }

    @GET
    public Map<String, InventoryItem> getInventory() {
        return inventoryStore;
    }
}

