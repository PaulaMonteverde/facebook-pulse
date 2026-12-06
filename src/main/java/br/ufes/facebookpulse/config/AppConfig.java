package br.ufes.facebookpulse.config;

import java.time.Duration;
import java.util.Arrays;
import java.util.List;

public record AppConfig(
        String bootstrapServers,
        String facebookMode,
        List<String> pageIds,
        Duration pollInterval,
        int facebookLimit,
        String facebookPageId,
        String facebookPageAccessToken,
        String facebookGraphVersion,
        List<String> keywords,
        int highEngagementReactions,
        int highEngagementComments,
        int rapidGrowthComments,
        Duration rapidGrowthWindow,
        int trendMinPosts,
        Duration trendWindow,
        Duration trendCooldown
) {
    public String streamsApplicationId() { return env("STREAMS_APPLICATION_ID", "facebook-pulse-v3"); }
    public String streamsStateDir() { return env("STREAMS_STATE_DIR", "target/kafka-streams"); }
    public int webPort() { return intEnv("WEB_PORT", 8080); }

    public String role() { return env("APP_ROLE", "all").toLowerCase(java.util.Locale.ROOT); }
    public String instanceId() { return env("INSTANCE_ID", "local"); }
    public int streamThreads() { return intEnv("STREAMS_THREADS", 1); }
    public int topicPartitions() { return intEnv("KAFKA_PARTITIONS", 6); }
    public short replicationFactor() { return (short) intEnv("KAFKA_REPLICATION_FACTOR", 3); }
    public String dashboardGroup() { return env("DASHBOARD_GROUP", "dashboard-" + instanceId()); }

    public static AppConfig fromEnv() {
        return new AppConfig(
                env("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092,localhost:29092,localhost:39092"),
                env("FACEBOOK_MODE", "mock"),
                csv("FACEBOOK_PAGE_IDS", env("FACEBOOK_PAGE_ID", "mock-page")),
                Duration.ofSeconds(intEnv("FACEBOOK_POLL_SECONDS", 30)),
                intEnv("FACEBOOK_LIMIT", 25),
                env("FACEBOOK_PAGE_ID", ""),
                env("FACEBOOK_PAGE_ACCESS_TOKEN", ""),
                env("FACEBOOK_GRAPH_VERSION", "v24.0"),
                csv("MONITORED_KEYWORDS", "openai,chatgpt,gemini,claude,artificial intelligence"),
                intEnv("HIGH_ENGAGEMENT_REACTIONS", 500),
                intEnv("HIGH_ENGAGEMENT_COMMENTS", 100),
                intEnv("RAPID_GROWTH_COMMENTS", 50),
                Duration.ofMinutes(intEnv("RAPID_GROWTH_WINDOW_MINUTES", 10)),
                intEnv("TREND_MIN_POSTS", 5),
                Duration.ofMinutes(intEnv("TREND_WINDOW_MINUTES", 10)),
                Duration.ofMinutes(intEnv("TREND_COOLDOWN_MINUTES", 10))
        );
    }

    private static String env(String name, String defaultValue) {
        String value = System.getenv(name);
        if (value == null) value = LocalEnv.get(name);
        return value == null || value.isBlank() ? defaultValue : value.trim();
    }

    private static int intEnv(String name, int defaultValue) {
        return Integer.parseInt(env(name, Integer.toString(defaultValue)));
    }

    private static List<String> csv(String name, String defaultValue) {
        return Arrays.stream(env(name, defaultValue).split(","))
                .map(String::trim)
                .filter(s -> !s.isBlank())
                .toList();
    }
}
