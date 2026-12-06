package br.ufes.facebookpulse.consumer;

import br.ufes.facebookpulse.config.AppConfig;
import br.ufes.facebookpulse.kafka.KafkaSupport;
import br.ufes.facebookpulse.model.FacebookPostEvent;
import br.ufes.facebookpulse.model.TrendEvent;
import br.ufes.facebookpulse.util.Json;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.time.Duration;
import java.time.Instant;
import java.util.*;

/** Reference from stage 1. Not started by App; active rules live in PulseTopology. */
@Deprecated
public final class TrendDetectorConsumer implements Runnable {
    private record Occurrence(String postId, String pageId, Instant observedAt) {}

    private final AppConfig config;
    private final Map<String, Deque<Occurrence>> occurrences = new HashMap<>();
    private final Map<String, Instant> lastEmitted = new HashMap<>();

    public TrendDetectorConsumer(AppConfig config) { this.config = config; }

    @Override
    public void run() {
        try (KafkaConsumer<String, String> consumer = KafkaSupport.consumer(config.bootstrapServers(), "trend-detector");
             KafkaProducer<String, String> producer = KafkaSupport.producer(config.bootstrapServers())) {
            consumer.subscribe(List.of(KafkaSupport.POSTS_TOPIC));
            while (!Thread.currentThread().isInterrupted()) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
                for (ConsumerRecord<String, String> record : records) {
                    FacebookPostEvent post = Json.read(record.value(), FacebookPostEvent.class);
                    String content = (post.titulo() + " " + post.texto()).toLowerCase(Locale.ROOT);
                    for (String keyword : config.keywords()) {
                        String normalized = keyword.toLowerCase(Locale.ROOT);
                        if (content.contains(normalized)) {
                            register(normalized, post, producer);
                        }
                    }
                }
            }
        }
    }

    private void register(String keyword, FacebookPostEvent post, KafkaProducer<String, String> producer) {
        Instant now = post.observadoEm();
        Deque<Occurrence> queue = occurrences.computeIfAbsent(keyword, k -> new ArrayDeque<>());
        Instant cutoff = now.minus(config.trendWindow());
        while (!queue.isEmpty() && queue.peekFirst().observedAt().isBefore(cutoff)) {
            queue.removeFirst();
        }

        boolean alreadyInWindow = queue.stream().anyMatch(o -> o.postId().equals(post.postId()));
        if (!alreadyInWindow) {
            queue.addLast(new Occurrence(post.postId(), post.pageId(), now));
        }

        Instant last = lastEmitted.get(keyword);
        boolean cooldownOk = last == null || now.isAfter(last.plus(config.trendCooldown()));
        if (queue.size() >= config.trendMinPosts() && cooldownOk) {
            List<String> postIds = queue.stream().map(Occurrence::postId).distinct().toList();
            List<String> pageIds = queue.stream().map(Occurrence::pageId).distinct().toList();
            TrendEvent trend = new TrendEvent(
                    "TRENDING_TOPIC", keyword, postIds.size(), (int) config.trendWindow().toMinutes(),
                    postIds, pageIds, Instant.now()
            );
            producer.send(new ProducerRecord<>(KafkaSupport.TRENDS_TOPIC, keyword, Json.write(trend)));
            lastEmitted.put(keyword, now);
        }
    }
}
