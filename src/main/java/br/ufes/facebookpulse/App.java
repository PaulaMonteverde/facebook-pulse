package br.ufes.facebookpulse;

import br.ufes.facebookpulse.config.AppConfig;
import br.ufes.facebookpulse.consumer.OutputConsumer;
import br.ufes.facebookpulse.producer.FacebookProducer;
import br.ufes.facebookpulse.facebook.*;
import br.ufes.facebookpulse.kafka.KafkaSupport;
import br.ufes.facebookpulse.streams.PulseTopology;
import br.ufes.facebookpulse.web.DashboardServer;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.streams.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;

public final class App {
    public static void main(String[] args) throws Exception {
        AppConfig config = AppConfig.fromEnv();
        FacebookClient client = switch (config.facebookMode().toLowerCase(Locale.ROOT)) {
            case "graph" -> new FacebookGraphClient(config.facebookPageId(), config.facebookPageAccessToken(), config.facebookGraphVersion());
            case "mock" -> new MockFacebookClient();
            default -> throw new IllegalArgumentException("FACEBOOK_MODE deve ser 'mock' ou 'graph'.");
        };
        if (config.trendMinPosts() < 2 || config.rapidGrowthComments() <= 0 || config.trendWindow().isZero()
                || config.trendWindow().isNegative() || config.rapidGrowthWindow().isZero()
                || config.rapidGrowthWindow().isNegative() || config.trendCooldown().isNegative())
            throw new IllegalArgumentException("Confira limiares e durações: janelas e crescimento devem ser positivos; TREND_MIN_POSTS >= 2.");
        createTopics(config.bootstrapServers());
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, config.streamsApplicationId());
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
        props.put(StreamsConfig.STATE_DIR_CONFIG, config.streamsStateDir());
        props.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 0);
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        props.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, 1);
        try (DashboardServer dashboard = new DashboardServer(config.webPort());
             KafkaStreams streams = new KafkaStreams(PulseTopology.build(config), props)) {
            streams.setStateListener((state, old) -> dashboard.streamsState(state.name()));
            List<Thread> threads = new ArrayList<>();
            Thread shutdown = new Thread(() -> {
                threads.forEach(Thread::interrupt);
                streams.close(Duration.ofSeconds(10));
                dashboard.close();
            }, "shutdown");
            Runtime.getRuntime().addShutdownHook(shutdown);
            try {
                dashboard.start();
                streams.start();
                threads.add(start("output", new OutputConsumer(config, dashboard)));
                threads.add(start("producer", new FacebookProducer(config, client)));
                System.out.printf("FacebookPulse (%s) · painel: http://localhost:%d%n", config.facebookMode(), config.webPort());
                threads.get(1).join();
            } finally {
                threads.forEach(Thread::interrupt);
                try { Runtime.getRuntime().removeShutdownHook(shutdown); } catch (IllegalStateException ignored) { }
            }
        }
    }
    private static void createTopics(String bootstrap) throws Exception {
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 30000))) {
            var topics = List.of(KafkaSupport.POSTS_TOPIC, KafkaSupport.ALERTS_TOPIC, KafkaSupport.TRENDS_TOPIC)
                    .stream().map(name -> new NewTopic(name, 1, (short) 1)).toList();
            for (var result : admin.createTopics(topics).values().entrySet()) {
                try { result.getValue().get(30, TimeUnit.SECONDS); }
                catch (java.util.concurrent.ExecutionException e) {
                    if (!(e.getCause() instanceof TopicExistsException)) throw e;
                }
            }
        }
    }
    private static Thread start(String name, Runnable runnable) {
        Thread thread = new Thread(runnable, name); thread.start(); return thread;
    }
}
