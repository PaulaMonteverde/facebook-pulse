package br.ufes.facebookpulse.web;

import br.ufes.facebookpulse.util.Json;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.*;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.Executors;

/** A bounded local projection; Kafka remains the event source. */
public final class DashboardServer implements AutoCloseable {
    private final HttpServer server;
    private final java.util.concurrent.ExecutorService executor = Executors.newFixedThreadPool(2);
    private final Deque<Map<String, Object>> events = new ArrayDeque<>();
    private volatile String streamsState = "CREATED";
    private long total;
    public DashboardServer(int port) throws IOException {
        server = HttpServer.create(new InetSocketAddress(System.getenv().getOrDefault("WEB_BIND_ADDRESS", "127.0.0.1"), port), 0);
        server.setExecutor(executor);
        server.createContext("/api/events", exchange -> {
            if (!exchange.getRequestMethod().equals("GET")) { respond(exchange, 405, "text/plain", "Método não permitido".getBytes(StandardCharsets.UTF_8)); return; }
            respond(exchange, 200, "application/json", snapshot().getBytes(StandardCharsets.UTF_8));
        });
        server.createContext("/", exchange -> {
            if (!exchange.getRequestURI().getPath().equals("/")) { respond(exchange, 404, "text/plain", new byte[0]); return; }
            try (InputStream in = DashboardServer.class.getResourceAsStream("/web/index.html")) {
                if (in == null) { respond(exchange, 500, "text/plain", new byte[0]); return; }
                respond(exchange, 200, "text/html", in.readAllBytes());
            }
        });
    }
    public void start() { server.start(); }
    public int port() { return server.getAddress().getPort(); }
    public void streamsState(String state) { streamsState = state; }
    public synchronized void accept(String topic, String json) {
        try {
            events.addFirst(Map.of("topic", topic, "event", Json.mapper().readTree(json)));
            total++;
            while (events.size() > 200) events.removeLast();
        } catch (IOException e) { System.err.println("Evento inválido no painel: " + e.getMessage()); }
    }
    public synchronized String snapshot() {
        return Json.write(Map.of("streamsState", streamsState, "total", total, "events", List.copyOf(events)));
    }
    private static void respond(HttpExchange e, int status, String mime, byte[] body) throws IOException {
        e.getResponseHeaders().set("Content-Type", mime + "; charset=utf-8");
        e.getResponseHeaders().set("Cache-Control", "no-store");
        e.getResponseHeaders().set("X-Content-Type-Options", "nosniff");
        e.sendResponseHeaders(status, body.length);
        try (var out = e.getResponseBody()) { out.write(body); }
        finally { e.close(); }
    }
    public void close() { server.stop(0); executor.shutdownNow(); }
}
