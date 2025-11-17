package com.iontrader;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.netty.bootstrap.Bootstrap;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.string.StringDecoder;
import io.netty.handler.codec.string.StringEncoder;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Consumer;

/**
 * ion-server-api-java
 * High-performance TCP client for IonTrader platform
 * Supports real-time quotes, trades, balance, user & symbol events
 */
public class IONPlatform implements AutoCloseable {

    private static final int RECONNECT_DELAY_MS = 4000;
    private static final int RESPONSE_TIMEOUT_MS = 30000;
    private static final int AUTO_SUBSCRIBE_DELAY_MS = 500;

    private final String url;
    private final String name;
    private final Map<String, Object> options;
    private final String token;
    private final boolean ignoreEvents;
    private final String prefix;
    private final String mode;

    private final EventLoopGroup group = new NioEventLoopGroup(1);
    private Channel channel;
    private final ConcurrentMap<String, CompletableFuture<JsonNode>> pending = new ConcurrentHashMap<>();
    private final Map<String, List<Consumer<JsonNode>>> emitter = new ConcurrentHashMap<>();
    private final ObjectMapper mapper = new ObjectMapper();
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1);
    private final Set<String> seenNotifyTokens = ConcurrentHashMap.newKeySet();

    public volatile boolean connected = false;
    private volatile boolean alive = true;
    private final List<String> autoSubscribe;

    /**
     * Create a new IONPlatform instance
     * @param url Host and port (e.g., 'host:8080')
     * @param name Identifier for logging
     * @param options Configuration map with keys:
     *                - autoSubscribe: List<String> - Auto-subscribe channels
     *                - ignoreEvents: Boolean - Disable event emission
     *                - prefix: String - Event prefix (default: 'ion')
     *                - mode: String - 'live' || 'demo' || ...
     * @param broker Optional broker object
     * @param ctx Optional context object
     * @param token JWT authentication token
     */
    public IONPlatform(String url, String name, Map<String, Object> options, Object broker, Object ctx, String token) {
        this.url = url;
        this.name = name;
        this.options = options != null ? Map.copyOf(options) : Map.of();
        this.token = token;

        this.ignoreEvents = (Boolean) this.options.getOrDefault("ignoreEvents", false);
        this.prefix = (String) this.options.getOrDefault("prefix", "ion");
        this.mode = (String) this.options.getOrDefault("mode", "live");

        this.autoSubscribe = this.options.containsKey("autoSubscribe")
                ? List.copyOf((List<String>) this.options.get("autoSubscribe"))
                : List.of();

        createSocket();
    }

    /**
     * Establish TCP connection and set up event handlers
     */
    private void createSocket() {
        this.connected = false;
        this.seenNotifyTokens.clear();

        String[] parts = url.split(":");
        String host = parts[0];
        int port = Integer.parseInt(parts[1]);

        new Bootstrap()
            .group(group)
            .channel(NioSocketChannel.class)
            .option(ChannelOption.SO_KEEPALIVE, true)
            .option(ChannelOption.TCP_NODELAY, true)
            .handler(new ChannelInitializer<SocketChannel>() {
                @Override
                protected void initChannel(SocketChannel ch) {
                    ch.pipeline().addLast(
                        new StringDecoder(StandardCharsets.UTF_8),
                        new StringEncoder(StandardCharsets.UTF_8),
                        new SimpleChannelInboundHandler<String>() {
                            private final StringBuilder buffer = new StringBuilder();

                            @Override
                            protected void channelRead0(ChannelHandlerContext ctx, String msg) {
                                buffer.append(msg);
                                processBuffer();
                            }

                            private void processBuffer() {
                                int pos;
                                while ((pos = buffer.indexOf("\r\n")) != -1) {
                                    String line = buffer.substring(0, pos);
                                    buffer.delete(0, pos + 2);
                                    if (!line.trim().isEmpty()) handleData(line);
                                }
                            }

                            @Override
                            public void channelActive(ChannelHandlerContext ctx) {
                                channel = ctx.channel();
                                connected = true;
                                seenNotifyTokens.clear();
                                System.out.println("[ION:" + name + "] Connected to " + url);

                                if (!autoSubscribe.isEmpty()) {
                                    scheduler.schedule(() -> {
                                        subscribe(autoSubscribe)
                                            .thenRun(() -> System.out.println("[ION:" + name + "] Auto-subscribed: " + String.join(", ", autoSubscribe)))
                                            .exceptionally(e -> {
                                                System.err.println("[ION:" + name + "] Auto-subscribe failed: " + e.getMessage());
                                                return null;
                                            });
                                    }, AUTO_SUBSCRIBE_DELAY_MS, TimeUnit.MILLISECONDS);
                                }
                            }

                            @Override
                            public void channelInactive(ChannelHandlerContext ctx) {
                                connected = false;
                                System.out.println("[ION:" + name + "] Connection closed");
                                if (alive && !scheduler.isShutdown()) {
                                    scheduler.schedule(IONPlatform.this::createSocket, RECONNECT_DELAY_MS, TimeUnit.MILLISECONDS);
                                }
                            }

                            @Override
                            public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
                                System.err.println("[ION:" + name + "] Socket error: " + cause.getMessage());
                                if (alive) {
                                    ctx.close();
                                }
                            }
                        }
                    );
                }
            })
            .connect(host, port);
    }

    /**
     * Handle incoming TCP data
     */
    private void handleData(String data) {
        try {
            String cleaned = data.replaceAll("[\\n\\r\\t]", "").trim();
            JsonNode node = mapper.readTree(cleaned);

            // === ARRAY MESSAGES ===
            if (node.isArray()) {
                String marker = node.get(0).asText();

                // Quote: ["t", symbol, bid, ask, timestamp]
                if ("t".equals(marker) && node.size() >= 4) {
                    handleQuote(node);
                }
                // Notify: ["n", msg, desc, token, status, level, user_id, time, data?, code]
                else if ("n".equals(marker) && node.size() >= 8) {
                    handleNotify(node);
                }
                // Symbols Reindex: ["sr", [[symbol, sym_index, sort_index], ...]]
                else if ("sr".equals(marker) && node.size() == 2) {
                    emit("symbols:reindex", node.get(1));
                }
                // Security Reindex: ["sc", [[sec_index, sort_index], ...]]
                else if ("sc".equals(marker) && node.size() == 2) {
                    emit("security:reindex", node.get(1));
                } else {
                    System.err.println("[ION:" + name + "] Unknown array message: " + node);
                }
            }
            // === JSON EVENT OBJECTS ===
            else if (node.has("event")) {
                handleEvent(node);
            }
            // === COMMAND RESPONSES (extID) ===
            else if (node.has("extID")) {
                String extId = node.get("extID").asText();
                CompletableFuture<JsonNode> f = pending.remove(extId);
                if (f != null) f.complete(node);
            } else {
                System.err.println("[ION:" + name + "] Unknown message: " + node);
            }
        } catch (Exception e) {
            System.err.println("[ION:" + name + "] Parse error: " + e.getMessage() + " | Data: " + data);
        }
    }

    /**
     * Handle quote message: ["t", symbol, bid, ask, timestamp]
     */
    private void handleQuote(JsonNode arr) {
        if (arr.size() < 4) return;

        String symbol = arr.get(1).asText();
        double bid = arr.get(2).asDouble();
        double ask = arr.get(3).asDouble();
        Instant timestamp = arr.size() >= 5 && !arr.get(4).isNull()
            ? Instant.ofEpochSecond(arr.get(4).asLong())
            : null;

        ObjectNode quote = mapper.createObjectNode();
        quote.put("symbol", symbol);
        quote.put("bid", bid);
        quote.put("ask", ask);
        if (timestamp != null) {
            quote.put("timestamp", timestamp.toString());
        }

        emit("quote", quote);
        emit("quote:" + symbol.toUpperCase(), quote);
    }

    /**
     * Handle notify message: ["n", msg, desc, token, status, level, user_id, time, data?, code]
     */
    private void handleNotify(JsonNode arr) {
        String token = arr.get(3).asText();
        if (!seenNotifyTokens.add(token)) return;

        String message = arr.get(1).asText("");
        String description = arr.get(2).asText("");
        String status = arr.get(4).asText("");
        int level = arr.get(5).asInt();
        String userId = arr.get(6).asText("");

        Instant createTime = arr.size() >= 8 && !arr.get(7).isNull()
            ? Instant.ofEpochSecond(arr.get(7).asLong())
            : null;

        ObjectNode data = mapper.createObjectNode();
        int code = 0;

        if (arr.size() >= 9 && arr.get(8).isObject()) {
            data = (ObjectNode) arr.get(8);
            if (arr.size() >= 10) {
                code = arr.get(9).asInt();
            }
        } else if (arr.size() >= 9) {
            code = arr.get(8).asInt();
        }

        ObjectNode notify = mapper.createObjectNode();
        notify.put("message", message);
        notify.put("description", description);
        notify.put("token", token);
        notify.put("status", status);
        notify.put("level", level);
        notify.put("user_id", userId);
        if (createTime != null) {
            notify.put("create_time", createTime.toString());
        }
        notify.set("data", data);
        notify.put("code", code);

        emit("notify", notify);
        emit("notify:" + level, notify);
    }

    /**
     * Handle event object: {event, type, data}
     */
    private void handleEvent(JsonNode obj) {
        String event = obj.get("event").asText();
        String type = obj.has("type") ? obj.get("type").asText() : null;
        JsonNode data = obj.has("data") ? obj.get("data") : null;

        ObjectNode eventObj = mapper.createObjectNode();
        eventObj.put("event", event);
        if (type != null) eventObj.put("type", type);
        if (data != null) eventObj.set("data", data);

        emit(event, eventObj);

        // Additional event routing
        if (data != null) {
            if (data.has("login")) {
                emit(event + ":" + data.get("login").asText(), eventObj);
            }
            if (data.has("symbol")) {
                emit(event + ":" + data.get("symbol").asText(), eventObj);
            }
            if (data.has("group")) {
                emit(event + ":" + data.get("group").asText(), eventObj);
            }
        }
    }

    /**
     * Send command (replaces dynamic proxy)
     * @param command Command name (e.g., "AddUser", "GetTrades")
     * @param data Command payload
     * @return CompletableFuture with response
     */
    public CompletableFuture<JsonNode> call(String command, Object data) {
        return send(Map.of("command", command, "data", data != null ? data : Map.of()));
    }

    /**
     * Low-level send method
     * @param payload Map with command, data, optional extID
     * @return CompletableFuture with response
     */
    public CompletableFuture<JsonNode> send(Map<String, Object> payload) {
        if (!connected) {
            return CompletableFuture.failedFuture(new IllegalStateException("[ION:" + name + "] Not connected"));
        }

        String extId = UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        Map<String, Object> msg = new HashMap<>(payload);
        msg.putIfAbsent("extID", extId);
        msg.put("__token", token);

        CompletableFuture<JsonNode> future = new CompletableFuture<>();
        pending.put(extId, future);

        scheduler.schedule(() -> {
            if (pending.remove(extId, future)) {
                future.completeExceptionally(new TimeoutException("[ION:" + name + "] Timeout for extID: " + extId));
            }
        }, RESPONSE_TIMEOUT_MS, TimeUnit.MILLISECONDS);

        try {
            channel.writeAndFlush(mapper.writeValueAsString(msg) + "\r\n");
        } catch (Exception e) {
            pending.remove(extId);
            future.completeExceptionally(e);
        }

        return future;
    }

    /**
     * Subscribe to market data channels
     * @param channels String or List<String> of symbols/channels
     * @return CompletableFuture with response
     */
    public CompletableFuture<JsonNode> subscribe(Object channels) {
        List<String> chanels = channels instanceof List
            ? (List<String>) channels
            : List.of(channels.toString());
        return call("Subscribe", Map.of("chanels", chanels));
    }

    /**
     * Unsubscribe from channels
     * @param channels String or List<String> of symbols to unsubscribe
     * @return CompletableFuture with response
     */
    public CompletableFuture<JsonNode> unsubscribe(Object channels) {
        List<String> chanels = channels instanceof List
            ? (List<String>) channels
            : List.of(channels.toString());
        return call("Unsubscribe", Map.of("chanels", chanels));
    }

    /**
     * Register event listener
     * @param event Event name (e.g., "quote", "trade:event", "quote:EURUSD")
     * @param listener Consumer that receives JsonNode
     * @return this for chaining
     */
    public IONPlatform on(String event, Consumer<JsonNode> listener) {
        emitter.computeIfAbsent(event, k -> new CopyOnWriteArrayList<>()).add(listener);
        return this;
    }

    /**
     * Emit event if not ignored
     */
    private void emit(String event, JsonNode data) {
        if (!ignoreEvents) {
            emitter.getOrDefault(event, List.of()).forEach(l -> {
                try {
                    l.accept(data);
                } catch (Exception e) {
                    System.err.println("[ION:" + name + "] Event handler error for '" + event + "': " + e.getMessage());
                }
            });
        }
    }

    /**
     * Gracefully close connection
     */
    public void destroy() {
        alive = false;
        if (channel != null) channel.close();
        group.shutdownGracefully();
        scheduler.shutdownNow();
        seenNotifyTokens.clear();
    }

    @Override
    public void close() {
        destroy();
    }

    // Getters
    public String getName() { return name; }
    public String getUrl() { return url; }
    public boolean isConnected() { return connected; }
    public String getMode() { return mode; }
}