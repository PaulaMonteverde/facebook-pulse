package br.ufes.facebookpulse.streams;

import br.ufes.facebookpulse.config.AppConfig;
import br.ufes.facebookpulse.kafka.KafkaSupport;
import br.ufes.facebookpulse.model.FacebookPostEvent;
import br.ufes.facebookpulse.util.Json;
import com.fasterxml.jackson.databind.JsonNode;
import org.apache.kafka.common.serialization.*;
import org.apache.kafka.streams.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.Path;
import java.time.*;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class PulseTopologyTest {
    @TempDir Path temp;
    TopologyTestDriver driver;
    TestInputTopic<String, FacebookPostEvent> input;
    TestOutputTopic<String, String> alerts, trends, newPosts;
    static final Instant BASE = Instant.parse("2026-12-06T12:00:00Z");
    @BeforeEach void open() {
        AppConfig c = new AppConfig("dummy:9092", "mock", List.of("page"), Duration.ofSeconds(30), 25,
                "", "", "v24.0", List.of("openai"), 500, 100, 50, Duration.ofMinutes(10), 5,
                Duration.ofMinutes(10), Duration.ofMinutes(10));
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "test");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        props.put(StreamsConfig.STATE_DIR_CONFIG, temp.toString());
        props.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 0);
        driver = new TopologyTestDriver(PulseTopology.build(c), props);
        input = driver.createInputTopic(KafkaSupport.POSTS_TOPIC, new StringSerializer(), new JsonSerde<>(FacebookPostEvent.class).serializer());
        alerts = driver.createOutputTopic(KafkaSupport.ALERTS_TOPIC, new StringDeserializer(), new StringDeserializer());
        newPosts = driver.createOutputTopic("facebook.new_posts", new StringDeserializer(), new StringDeserializer());
        trends = driver.createOutputTopic(KafkaSupport.TRENDS_TOPIC, new StringDeserializer(), new StringDeserializer());
    }
    @AfterEach void close() { if (driver != null) driver.close(); }
    void post(String id, long seconds, int comments, int reactions) { post(id,"page",seconds,comments,reactions); }
    void post(String id, String page, long seconds, int comments, int reactions) {
        var time = BASE.plusSeconds(seconds);
        input.pipeInput(id, new FacebookPostEvent(id,id,page,"OpenAI","news","author",reactions,comments,"",BASE,time),time);
    }
    List<JsonNode> events() { return alerts.readValuesToList().stream().map(s -> Json.read(s, JsonNode.class)).toList(); }
    long count(List<JsonNode> list, String type) { return list.stream().filter(e -> type.equals(e.path("tipo").asText())).count(); }
    @Test void detectsStatelessRules() {
        post("a",0,10,650);
        var es=events(); assertEquals(1,count(es,"HIGH_ENGAGEMENT")); assertEquals(1,count(es,"KEYWORD_DETECTED"));
        assertEquals(0,count(es,"RAPID_GROWTH"));
    }
    @Test void trendCountsDistinctPostsAndRespectsCooldown() {
        for(int i=0;i<5;i++) post("a",i,10,10);
        assertTrue(trends.isEmpty());
        for(int i=1;i<=4;i++) post("p"+i,10+i,10,10);
        var trend=Json.read(trends.readValue(),JsonNode.class);
        assertEquals(5,trend.path("quantidadePosts").asInt());
        assertEquals("COMPOSTO",trend.path("classificacao").asText());
        post("p5",20,10,10); assertTrue(trends.isEmpty());
    }
    @Test void expiredPostsDoNotFormTrendAndPagesAreIsolatedForBurst() {
        for(int i=0;i<4;i++) post("p"+i,i,10,10);
        post("late",601,10,10); assertTrue(trends.isEmpty());
        assertEquals(0,count(events(),"PAGE_ACTIVITY_BURST"));
    }
    @Test void burstIgnoresRepeatedSnapshotsAndEmitsOncePerWindow() {
        for(int i=0;i<5;i++)post("a",i,10,10);
        assertEquals(0,count(events(),"PAGE_ACTIVITY_BURST"));
        for(int i=1;i<=5;i++)post("p"+i,10+i,10,10);
        assertEquals(1,count(events(),"PAGE_ACTIVITY_BURST"));
    }
    @Test void growthJoinsHighEngagementAtSameObservation() {
        post("a",0,10,650);post("a",10,80,650);
        var es=events();assertEquals(1,count(es,"RAPID_GROWTH"));assertEquals(1,count(es,"VIRAL_POST"));
    }
    @Test void oldHighEngagementDoesNotMakeCurrentGrowthViral() {
        post("a",0,0,650);post("a",10,60,10);
        var es=events();assertEquals(1,count(es,"RAPID_GROWTH"));assertEquals(0,count(es,"VIRAL_POST"));
    }
    @Test void lateDuplicateAndExpiredSnapshotsDoNotGenerateGrowth() {
        post("a",10,0,10);post("a",9,70,10);post("a",10,70,10);post("a",611,70,10);
        assertEquals(0,count(events(),"RAPID_GROWTH"));
    }
    @Test void detectsStrictAllenOverlapOnce() {
        post("a",0,0,10);post("b",5,0,10);post("a",10,60,10);post("b",15,60,10);
        var es=events();assertEquals(1,count(es,"OVERLAPPING_GROWTH"));
        var e=es.stream().filter(n->n.path("tipo").asText().equals("OVERLAPPING_GROWTH")).findFirst().orElseThrow();
        assertEquals("overlaps",e.path("detalhes").path("relacao").asText());
    }
    @Test void meetingIntervalsAndDifferentPagesAreNotOverlaps() {
        post("a",0,0,10);post("b",10,0,10);post("a",10,60,10);post("b",20,60,10);
        post("c","other",25,0,10);post("d",30,0,10);post("c","other",35,60,10);post("d",40,60,10);
        assertEquals(0,count(events(),"OVERLAPPING_GROWTH"));
    }
    @Test void newPostDetectionKeepsIdentityAndFeedsDownstreamRules() {
        post("a",0,0,0);
        var newPost=Json.read(newPosts.readValue(),JsonNode.class);
        assertEquals("NEW_POST",newPost.path("tipo").asText());
        assertEquals("COMPOSTO",newPost.path("classificacao").asText());
        assertEquals("NEW_POST:page:a",newPost.path("eventId").asText());
        post("a",1,0,0); post("a",1,70,650); post("a",0,80,650);
        assertTrue(newPosts.isEmpty());
        assertEquals(1,count(events(),"KEYWORD_DETECTED"));
    }
    @Test void newPostIdentityIncludesPageAndSurvivesUpdates() {
        post("same","one",0,0,0); post("same","two",1,0,0); post("same","one",2,0,0);
        var values=newPosts.readValuesToList(); assertEquals(2,values.size());
        assertNotEquals(Json.read(values.get(0),JsonNode.class).path("eventId"),
                Json.read(values.get(1),JsonNode.class).path("eventId"));
    }
    @Test void highEngagementEmitsOnEntryAndCanRearmAfterExit() {
        post("a",0,0,650);post("a",1,0,650);post("a",1,0,650);
        var first=events();assertEquals(1,count(first,"HIGH_ENGAGEMENT"));
        assertTrue(first.stream().allMatch(e->"COMPOSTO".equals(e.path("classificacao").asText())));
        post("a",2,0,10);post("a",3,0,650);
        assertEquals(1,count(events(),"HIGH_ENGAGEMENT"));
        assertEquals(1,newPosts.getQueueSize());
    }
    @Test void repeatedSnapshotCannotDuplicateGrowthOrViral() {
        post("a",0,0,650);post("a",10,60,650);post("a",10,60,650);post("a",11,60,650);
        var es=events();assertEquals(1,count(es,"RAPID_GROWTH"));assertEquals(1,count(es,"VIRAL_POST"));
    }
    @Test void postArrivingInNewWindowIsNotANewPublicationAgain() {
        for(int i=0;i<5;i++)post("p"+i,i,0,0);
        events();trends.readValuesToList();newPosts.readValuesToList();
        for(int i=0;i<5;i++)post("p"+i,601+i,0,0);
        assertTrue(newPosts.isEmpty());assertTrue(trends.isEmpty());
        assertEquals(0,count(events(),"PAGE_ACTIVITY_BURST"));
    }
    @Test void ignoresTombstones() { input.pipeInput("a",null,BASE); assertTrue(alerts.isEmpty()); }
}
