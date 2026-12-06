package br.ufes.facebookpulse.integration;

import br.ufes.facebookpulse.kafka.KafkaSupport;
import br.ufes.facebookpulse.model.FacebookPostEvent;
import br.ufes.facebookpulse.util.Json;
import br.ufes.facebookpulse.web.DashboardServer;
import com.fasterxml.jackson.databind.JsonNode;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.utils.Utils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import static org.junit.jupiter.api.Assertions.*;

/** Real three-broker cluster and TWO separate JVMs, not the in-memory TopologyTestDriver. */
@EnabledIfEnvironmentVariable(named="RUN_KAFKA_INTEGRATION", matches="true")
class DistributedIntegrationTest {
    private final String bootstrap = System.getenv().getOrDefault("KAFKA_IT_BOOTSTRAP", "localhost:19092,localhost:29092,localhost:39092");
    private final String run = "smoke-" + UUID.randomUUID().toString().substring(0,8);
    private final String group = "facebook-pulse-" + run;
    private final Path evidence = Path.of("target", run);
    private final List<Process> processes = new ArrayList<>();

    Process worker(String id) throws Exception {
        Files.createDirectories(evidence);
        var builder = new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),
                "-Xms48m", "-Xmx192m", "-XX:ActiveProcessorCount=2", "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn",
                "-jar", "target/facebook-pulse-1.0.0.jar");
        var env = builder.environment();
        env.put("APP_ROLE","streams"); env.put("INSTANCE_ID",id);
        env.put("KAFKA_BOOTSTRAP_SERVERS",bootstrap); env.put("STREAMS_APPLICATION_ID",group);
        env.put("STREAMS_THREADS","1");env.put("KAFKA_PARTITIONS","6");env.put("KAFKA_REPLICATION_FACTOR","3");
        env.put("STREAMS_STATE_DIR",evidence.resolve(id).toAbsolutePath().toString());
        builder.redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.appendTo(evidence.resolve(id+".log").toFile()));
        Process process=builder.start();processes.add(process);return process;
    }
    void waitFor(BooleanSupplier condition, String message) throws Exception {
        long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(120);
        while(System.nanoTime()<deadline) {
            if(condition.getAsBoolean())return;
            Thread.sleep(500);
        }
        fail(message+"; veja "+evidence);
    }
    ConsumerGroupDescription description(Admin admin) {
        try { return admin.describeConsumerGroups(List.of(group)).all().get(5,TimeUnit.SECONDS).get(group); }
        catch(Exception e){return null;}
    }
    boolean assigned(Admin admin,int expected) {
        var d=description(admin);
        return d!=null && d.members().size()==expected && d.members().stream().allMatch(m->
                m.assignment().topicPartitions().stream().anyMatch(p->p.topic().equals(KafkaSupport.POSTS_TOPIC)
                        ||p.topic().equals(KafkaSupport.PRIMITIVES_TOPIC)));
    }
    FacebookPostEvent post(String page,int index,int seconds,int comments) {
        Instant base=Instant.parse("2026-12-06T12:00:00Z");
        String id=run+":"+page+":"+index;
        return new FacebookPostEvent(id,id,page,"OpenAI","artificial intelligence","mock",index==1?650:10,
                comments,"",base,base.plusSeconds(seconds));
    }
    void send(KafkaProducer<String,String> producer,FacebookPostEvent p) throws Exception {
        var m=producer.send(new ProducerRecord<>(KafkaSupport.POSTS_TOPIC,p.pageId(),Json.write(p))).get(15,TimeUnit.SECONDS);
        System.out.printf("SMOKE producer page=%s partition=%d offset=%d%n",p.pageId(),m.partition(),m.offset());
    }
    @Test void distributesTasksDetectsBothClassesAndRestoresDeduplicationAfterFailover() throws Exception {
        assertTrue(Files.exists(Path.of("target/facebook-pulse-1.0.0.jar")),"Execute mvn package primeiro");
        try(Admin admin=Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,bootstrap));
            var producer1=KafkaSupport.producer(bootstrap);var producer2=KafkaSupport.producer(bootstrap);
            var output=KafkaSupport.consumer(bootstrap,run+"-assertions");var dashboard=new DashboardServer(0)) {
            assertEquals(3,admin.describeCluster().nodes().get(30,TimeUnit.SECONDS).size());
            Process first=worker("worker-1");worker("worker-2");
            waitFor(()->assigned(admin,2),"As duas JVMs precisam possuir partições de entrada");
            var assignment=description(admin);
            Files.writeString(evidence.resolve("assignment.txt"),assignment.toString());
            System.out.println("SMOKE DISTRIBUTION "+assignment);
            var topics=List.of(KafkaSupport.POSTS_TOPIC,KafkaSupport.PRIMITIVES_TOPIC,KafkaSupport.ALERTS_TOPIC,KafkaSupport.TRENDS_TOPIC);
            for(var topic:admin.describeTopics(topics).allTopicNames().get(30,TimeUnit.SECONDS).values()) {
                assertEquals(6,topic.partitions().size());
                for(var partition:topic.partitions()) {assertEquals(3,partition.replicas().size());assertEquals(3,partition.isr().size());}
            }
            // Select one Page key per partition; hashing never guarantees different keys land separately.
            Map<Integer,String> pages=new TreeMap<>();
            for(int n=0;pages.size()<6;n++) {
                String page=run+"-page-"+n;
                pages.putIfAbsent(Utils.toPositive(Utils.murmur2(page.getBytes(StandardCharsets.UTF_8)))%6,page);
            }
            output.subscribe(List.of(KafkaSupport.PRIMITIVES_TOPIC,KafkaSupport.ALERTS_TOPIC,KafkaSupport.TRENDS_TOPIC));
            for(var entry:pages.entrySet()) {
                var producer=entry.getKey()%2==0?producer1:producer2;
                for(int i=0;i<5;i++)send(producer,post(entry.getValue(),i,i,0));
                send(producer,post(entry.getValue(),0,10,70));send(producer,post(entry.getValue(),1,11,70));
            }
            Set<String> types=new HashSet<>(),ids=new HashSet<>();List<String> duplicateIds=new ArrayList<>();
            dashboard.start();
            long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(100);
            while(System.nanoTime()<deadline && (ids.size()<30||types.size()<8)) {
                collect(output,types,ids,duplicateIds,dashboard);
            }
            assertEquals(Set.of("NEW_POST","KEYWORD_DETECTED","HIGH_ENGAGEMENT","RAPID_GROWTH",
                    "TRENDING_TOPIC","VIRAL_POST","PAGE_ACTIVITY_BURST","OVERLAPPING_GROWTH"),types);
            assertEquals(30,ids.size());assertTrue(duplicateIds.isEmpty());
            // Stop one process. Its tasks and persistent identity stores must migrate to the survivor.
            first.destroy();assertTrue(first.waitFor(30,TimeUnit.SECONDS));
            waitFor(()->assigned(admin,1),"A instância sobrevivente precisa assumir as partições");
            Thread.sleep(3000);
            for(String page:pages.values())for(int i=0;i<5;i++)send(producer1,post(page,i,30+i,70));
            // A downstream marker proves all replayed snapshots crossed the state stores, not just a timer.
            for(String page:pages.values())send(producer2,post(page,99,50,0));
            deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(60);
            while(System.nanoTime()<deadline&&ids.size()<36)collect(output,types,ids,duplicateIds,dashboard);
            assertEquals(36,ids.size());assertTrue(duplicateIds.isEmpty(),"Rebalance não pode recriar NEW_POST");
            JsonNode snapshot=Json.read(dashboard.snapshot(),JsonNode.class);
            assertTrue(snapshot.path("events").size()>0);
            Files.writeString(evidence.resolve("results.json"),Json.write(Map.of("brokers",3,"partitions",6,
                    "replicas",3,"types",types,"uniquePrimitives",ids.size(),"duplicates",duplicateIds,
                    "failover","passed","workerPids",processes.stream().map(Process::pid).toList())));
            System.out.println("SMOKE PASSED "+evidence.toAbsolutePath());
        } finally {
            for(Process process:processes)if(process.isAlive()){process.destroy();process.waitFor(20,TimeUnit.SECONDS);if(process.isAlive())process.destroyForcibly();}
        }
    }
    private void collect(KafkaConsumer<String,String> output,Set<String> types,Set<String> ids,
                         List<String> duplicates,DashboardServer dashboard) {
        for(var record:output.poll(Duration.ofMillis(500))) {
            JsonNode event=Json.read(record.value(),JsonNode.class);
            boolean ours=event.path("postId").asText().startsWith(run)
                    ||(event.path("postIds").isArray()&&event.path("postIds").toString().contains(run))
                    ||event.path("pageId").asText().startsWith(run);
            if(!ours)continue;
            String type=event.path("tipo").asText();types.add(type);
            assertEquals(type.equals("NEW_POST")?"SIMPLES":"COMPLEXO",event.path("classificacao").asText());
            if(type.equals("NEW_POST")&&!ids.add(event.path("eventId").asText()))duplicates.add(event.path("eventId").asText());
            dashboard.accept(record.topic(),record.value());
        }
    }
}
