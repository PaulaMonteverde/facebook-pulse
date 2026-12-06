package br.ufes.facebookpulse.consumer;

import br.ufes.facebookpulse.config.AppConfig;
import br.ufes.facebookpulse.kafka.KafkaSupport;
import br.ufes.facebookpulse.model.AlertEvent;
import br.ufes.facebookpulse.model.FacebookPostEvent;
import br.ufes.facebookpulse.util.Json;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Reference from stage 1. Not started by App; active rules live in PulseTopology. */
@Deprecated
public final class GrowthConsumer implements Runnable {
    private record Snapshot(int comments, Instant observedAt) {}

    private final AppConfig config;
    private final Map<String, Snapshot> previous = new HashMap<>();

    public GrowthConsumer(AppConfig config) { this.config = config; }

    @Override
    public void run() {
        try (KafkaConsumer<String, String> consumer = KafkaSupport.consumer(config.bootstrapServers(), "growth-detector");
             KafkaProducer<String, String> producer = KafkaSupport.producer(config.bootstrapServers())) {
            consumer.subscribe(List.of(KafkaSupport.POSTS_TOPIC));
            while (!Thread.currentThread().isInterrupted()) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
                for (ConsumerRecord<String, String> record : records) {
                    FacebookPostEvent post = Json.read(record.value(), FacebookPostEvent.class);
                    Snapshot old = previous.put(post.postId(), new Snapshot(post.numeroComentarios(), post.observadoEm()));
                    if (old == null) continue;

                    int growth = post.numeroComentarios() - old.comments();
                    Duration elapsed = Duration.between(old.observedAt(), post.observadoEm());
                    if (!elapsed.isNegative() && elapsed.compareTo(config.rapidGrowthWindow()) <= 0 &&
                            growth >= config.rapidGrowthComments()) {
                        AlertEvent alert = new AlertEvent(
                                "RAPID_GROWTH", post.postId(), post.pageId(),
                                "Post crescendo rapidamente",
                                Instant.now(), Map.of(
                                        "comentariosAnteriores", old.comments(),
                                        "comentariosAtuais", post.numeroComentarios(),
                                        "crescimento", growth,
                                        "segundos", elapsed.toSeconds())
                        );
                        producer.send(new ProducerRecord<>(KafkaSupport.ALERTS_TOPIC, post.postId(), Json.write(alert)));
                    }
                }
            }
        }
    }
}
