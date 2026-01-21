package com.scaletrade.example;

import com.scaletrade.STPlatform;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.List;
import java.util.Map;

/**
 * ScaleTrade API Example
 * Demonstrates full event handling and subscribe/unsubscribe
 */
public class ConsoleExample {

    public static void main(String[] args) throws InterruptedException {
        String url = "broker.scaletrade.com:8080";
        String name = "scaletrade-example-java";
        String token = "your-jwt-auth-token";

        STPlatform platform = new STPlatform(
            url,
            name,
            Map.of("autoSubscribe", List.of("EURUSD", "BTCUSD")),
            null,
            null,
            token
        );

        // === EVENTS ===

        // All quotes
        platform.on("quote", q -> {
            System.out.printf("[QUOTE] %s: %s/%s%n",
                q.get("symbol").asText(),
                q.get("bid").asDouble(),
                q.get("ask").asDouble()
            );
        });

        // Specific symbol quote
        platform.on("quote:EURUSD", q -> {
            System.out.printf("[EURUSD] Bid: %s%n", q.get("bid").asDouble());
        });

        // Notifications
        platform.on("notify", n -> {
            String level = switch (n.get("level").asInt()) {
                case 10 -> "INFO";
                case 20 -> "WARN";
                case 30 -> "ERROR";
                case 40 -> "PROMO";
                default -> String.valueOf(n.get("level").asInt());
            };
            System.out.printf("[NOTIFY:%s] %s%n", level, n.get("message").asText());
        });

        // Trade events
        platform.on("trade:event", e -> {
            JsonNode d = e.get("data");
            String cmd = d.get("cmd").asInt() == 0 ? "BUY" :
                        d.get("cmd").asInt() == 1 ? "SELL" : "UNKNOWN";
            System.out.printf("[TRADE #%s] %s %s %s @ %s (P&L: %s)%n",
                d.get("order").asText(),
                cmd,
                d.get("volume").asDouble(),
                d.get("symbol").asText(),
                d.get("open_price").asDouble(),
                d.get("profit").asDouble()
            );
        });

        // Balance events
        platform.on("balance:event", e -> {
            JsonNode d = e.get("data");
            System.out.printf("[BALANCE] %s | Balance: %s | Equity: %s | Margin: %s%%%n",
                d.get("login").asText(),
                d.get("balance").asDouble(),
                d.get("equity").asDouble(),
                d.get("margin_level").asDouble()
            );
        });

        // User events
        platform.on("user:event", e -> {
            JsonNode d = e.get("data");
            System.out.printf("[USER] %s | %s | Group: %s | Leverage: %s%n",
                d.get("login").asText(),
                d.get("name").asText(),
                d.get("group").asText(),
                d.get("leverage").asInt()
            );
        });

        // Symbol events
        platform.on("symbol:event", e -> {
            JsonNode d = e.get("data");
            System.out.printf("[SYMBOL] %s | Spread: %s | Swap Long: %s%n",
                d.get("symbol").asText(),
                d.has("spread") ? d.get("spread").asInt() : "N/A",
                d.has("swap_long") ? d.get("swap_long").asDouble() : "N/A"
            );
        });

        // Group events
        platform.on("group:event", e -> {
            JsonNode d = e.get("data");
            System.out.printf("[GROUP] %s | Default Leverage: %s%n",
                d.get("group").asText(),
                d.has("default_leverage") ? d.get("default_leverage").asInt() : "N/A"
            );
        });

        // Symbols reindex
        platform.on("symbols:reindex", list -> {
            System.out.printf("[SYMBOLS:REINDEX] %d symbols updated%n", list.size());
        });

        // Security reindex
        platform.on("security:reindex", list -> {
            System.out.printf("[SECURITY:REINDEX] %d groups updated%n", list.size());
        });

        // === COMMANDS ===
        Thread.sleep(2000);

        if (!platform.isConnected()) {
            System.err.println("Not connected");
            System.exit(1);
        }

        try {
            // Subscribe to additional symbol
            platform.subscribe("GBPUSD")
                .thenAccept(resp -> System.out.println("✓ Subscribed to GBPUSD"))
                .exceptionally(err -> {
                    System.err.println("✗ Subscribe failed: " + err.getMessage());
                    return null;
                });

            // Create user
            platform.call("AddUser", Map.of(
                "group", "TestGroup",
                "name", "John Doe",
                "password", "pass123",
                "leverage", 100,
                "enable", 1,
                "email", "john@example" + System.currentTimeMillis() + ".com"
            ))
            .thenAccept(resp -> System.out.println("✓ User created: " + resp))
            .exceptionally(err -> {
                System.err.println("✗ AddUser failed: " + err.getMessage());
                return null;
            });

            // Unsubscribe after 10s
            Thread.sleep(10000);
            platform.unsubscribe("BTCUSD")
                .thenAccept(resp -> System.out.println("✓ Unsubscribed from BTCUSD"))
                .exceptionally(err -> {
                    System.err.println("✗ Unsubscribe failed: " + err.getMessage());
                    return null;
                });

        } catch (Exception e) {
            System.err.println("Command error: " + e.getMessage());
        }

        // Auto shutdown after 30s
        Thread.sleep(30000);
        System.out.println("Shutting down...");
        platform.destroy();
        System.exit(0);
    }
}