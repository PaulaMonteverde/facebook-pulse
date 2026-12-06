package br.ufes.facebookpulse;

import br.ufes.facebookpulse.config.AppConfig;
import br.ufes.facebookpulse.consumer.OutputConsumer;
import br.ufes.facebookpulse.producer.FacebookProducer;
import br.ufes.facebookpulse.facebook.*;
import br.ufes.facebookpulse.kafka.KafkaSupport;
import br.ufes.facebookpulse.streams.PulseTopology;
import br.ufes.facebookpulse.streams.BoundedRocksDbConfig;
import br.ufes.facebookpulse.web.DashboardServer;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.streams.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;

/** Independent roles share Kafka, never in-memory queues between processes. */
public final class App {
    public static void main(String[] args) throws Exception {
        AppConfig c = AppConfig.fromEnv();
        if (!Set.of("all", "producer", "streams", "dashboard").contains(c.role()))
            throw new IllegalArgumentException("APP_ROLE: all, producer, streams ou dashboard");
        if (c.trendMinPosts() < 2 || c.rapidGrowthComments() <= 0 || c.trendWindow().isZero()
                || c.trendWindow().isNegative() || c.rapidGrowthWindow().isZero()
                || c.rapidGrowthWindow().isNegative() || c.trendCooldown().isNegative()
                || c.streamThreads() < 1 || c.topicPartitions() < 1 || c.replicationFactor() < 1
                || c.pollInterval().isNegative() || c.pollInterval().isZero())
            throw new IllegalArgumentException("Confira limiares, durações, partições, réplicas e threads.");
        createTopics(c);
        boolean all = c.role().equals("all");
        DashboardServer dashboard = all || c.role().equals("dashboard") ? new DashboardServer(c.webPort()) : null;
        KafkaStreams streams = all || c.role().equals("streams")
                ? new KafkaStreams(PulseTopology.build(c), streamsProperties(c)) : null;
        var threads = new CopyOnWriteArrayList<Thread>();
        var finished = new CountDownLatch(1);
        var failure = new java.util.concurrent.atomic.AtomicReference<Throwable>();
        var monitor = Executors.newSingleThreadScheduledExecutor();
        Thread shutdown = new Thread(() -> {
            threads.forEach(Thread::interrupt);
            monitor.shutdownNow();
            if (streams != null) streams.close(Duration.ofSeconds(15));
            if (dashboard != null) dashboard.close();
            finished.countDown();
        }, "shutdown");
        Runtime.getRuntime().addShutdownHook(shutdown);
        try {
            if (dashboard != null) {
                dashboard.streamsState(streams == null ? "PROCESSAMENTO EXTERNO" : "CREATED");
                dashboard.start();
                System.out.printf("Painel: http://localhost:%d%n", c.webPort());
                threads.add(start("output-" + c.instanceId(), new OutputConsumer(c, dashboard), finished, failure));
            }
            if (streams != null) {
                streams.setStateListener((state, old) -> {
                    System.out.printf("[STREAMS %s] %s -> %s%n", c.instanceId(), old, state);
                    if (dashboard != null) dashboard.streamsState(state.name());
                    if (state == KafkaStreams.State.ERROR) {
                        failure.compareAndSet(null, new IllegalStateException("Streams entrou em ERROR"));
                        finished.countDown();
                    }
                });
                streams.start();
                monitor.scheduleWithFixedDelay(() -> logAssignment(c.instanceId(), streams), 5, 15, TimeUnit.SECONDS);
            }
            if (all || c.role().equals("producer")) {
                // One configured Page/token pair per real API producer; mock may poll many pages.
                FacebookClient client = switch (c.facebookMode().toLowerCase(Locale.ROOT)) {
                    case "graph" -> {
                        if (!c.pageIds().equals(List.of(c.facebookPageId())))
                            throw new IllegalArgumentException("Em graph, use um produtor por par Página/token; FACEBOOK_PAGE_IDS deve conter somente FACEBOOK_PAGE_ID.");
                        yield new FacebookGraphClient(c.facebookPageId(), c.facebookPageAccessToken(), c.facebookGraphVersion());
                    }
                    case "mock" -> new MockFacebookClient();
                    default -> throw new IllegalArgumentException("FACEBOOK_MODE deve ser mock ou graph.");
                };
                threads.add(start("producer-" + c.instanceId(), new FacebookProducer(c, client), finished, failure));
            }
            System.out.printf("FacebookPulse role=%s instance=%s partitions=%d replication=%d threads=%d%n",
                    c.role(), c.instanceId(), c.topicPartitions(), c.replicationFactor(), c.streamThreads());
            finished.await();
            if (failure.get() != null) throw new IllegalStateException("Componente encerrado com erro", failure.get());
        } finally {
            shutdown.run();
            for (Thread thread : threads) thread.join(5000);
            try { Runtime.getRuntime().removeShutdownHook(shutdown); } catch (IllegalStateException ignored) { }
        }
    }

    public static Properties streamsProperties(AppConfig c) {
        Properties p = new Properties();
        p.put(StreamsConfig.APPLICATION_ID_CONFIG, c.streamsApplicationId());
        p.put(StreamsConfig.CLIENT_ID_CONFIG, c.instanceId());
        p.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, c.bootstrapServers());
        p.put(StreamsConfig.STATE_DIR_CONFIG, c.streamsStateDir());
        p.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, c.streamThreads());
        p.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 0);
        p.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        p.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, (int)c.replicationFactor());
        p.put(StreamsConfig.ROCKSDB_CONFIG_SETTER_CLASS_CONFIG, BoundedRocksDbConfig.class);
        p.put(StreamsConfig.topicPrefix("min.insync.replicas"), c.replicationFactor() >= 3 ? "2" : "1");
        return p;
    }

    private static void logAssignment(String id, KafkaStreams streams) {
        if (streams.state() != KafkaStreams.State.RUNNING) return;
        for (var thread : streams.metadataForLocalThreads()) {
            System.out.printf("[ASSIGNMENT %s] thread=%s active=%s standby=%s%n",
                    id, thread.threadName(), thread.activeTasks(), thread.standbyTasks());
        }
    }

    public static void createTopics(AppConfig c) throws Exception {
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, c.bootstrapServers(),
                AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 60000))) {
            var names = List.of(KafkaSupport.POSTS_TOPIC, KafkaSupport.PRIMITIVES_TOPIC,
                    KafkaSupport.ALERTS_TOPIC, KafkaSupport.TRENDS_TOPIC);
            var topics = names.stream().map(name -> new NewTopic(name, c.topicPartitions(), c.replicationFactor())
                    .configs(Map.of("min.insync.replicas", c.replicationFactor() >= 3 ? "2" : "1"))).toList();
            for (var result : admin.createTopics(topics).values().values()) {
                try { result.get(60, TimeUnit.SECONDS); }
                catch (ExecutionException e) { if (!(e.getCause() instanceof TopicExistsException)) throw e; }
            }
            for (var topic : admin.describeTopics(names).allTopicNames().get(60, TimeUnit.SECONDS).values()) {
                if (topic.partitions().size() != c.topicPartitions() || topic.partitions().stream()
                        .anyMatch(p -> p.replicas().size() != c.replicationFactor()))
                    throw new IllegalStateException("Tópico " + topic.name() + " tem topologia antiga. Use o cluster novo ou faça uma migração explícita; dados não serão apagados automaticamente.");
            }
        }
    }
    private static Thread start(String name, Runnable runnable, CountDownLatch finished,
                                java.util.concurrent.atomic.AtomicReference<Throwable> failure) {
        Thread thread = new Thread(() -> {
            try { runnable.run(); }
            catch (Throwable error) { failure.compareAndSet(null, error); }
            finally { finished.countDown(); }
        }, name);
        thread.start();
        return thread;
    }
}
