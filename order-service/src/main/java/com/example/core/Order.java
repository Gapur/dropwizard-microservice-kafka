package com.example.core;

public class Order {
    private String id;
    private String item;
    private int quantity;

    public String getId() { return id; }

    public void setId(String id) { this.id = id; }

    public String getItem() { return item; }

    public void setItem(String item) { this.item = item; }

    public int getQuantity() { return quantity; }

    public void setQuantity(int quantity) { this.quantity = quantity; }

    public String toJson() {
        return String.format("{\"id\":\"%s\",\"item\":\"%s\",\"quantity\":%d}", id, item, quantity);
    }
}

