package br.ufes.facebookpulse.web;

import br.ufes.facebookpulse.util.Json;
import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.Test;
import java.net.URI;
import java.net.http.*;
import static org.junit.jupiter.api.Assertions.*;

class DashboardServerTest {
    @Test void servesPageAndBoundedEventHistory() throws Exception {
        try (var dashboard = new DashboardServer(0)) {
            dashboard.start(); dashboard.streamsState("RUNNING");
            for (int i=0;i<205;i++) dashboard.accept("facebook.alerts", "{\"tipo\":\"TEST\",\"sequence\":"+i+"}");
            var client=HttpClient.newHttpClient();
            String base="http://127.0.0.1:"+dashboard.port();
            var page=client.send(HttpRequest.newBuilder(URI.create(base+"/")).build(),HttpResponse.BodyHandlers.ofString());
            assertEquals(200,page.statusCode()); assertTrue(page.body().contains("Facebook<span>Pulse"));
            var response=client.send(HttpRequest.newBuilder(URI.create(base+"/api/events")).build(),HttpResponse.BodyHandlers.ofString());
            assertEquals(200,response.statusCode());
            JsonNode data=Json.read(response.body(),JsonNode.class);
            assertEquals("RUNNING",data.path("streamsState").asText()); assertEquals(205,data.path("total").asInt());
            assertEquals(200,data.path("events").size());
            assertEquals(204,data.path("events").get(0).path("event").path("sequence").asInt());
            assertEquals(404,client.send(HttpRequest.newBuilder(URI.create(base+"/missing")).build(),HttpResponse.BodyHandlers.discarding()).statusCode());
        }
    }
}
