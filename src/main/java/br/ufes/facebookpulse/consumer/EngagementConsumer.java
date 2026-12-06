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
import java.util.List;
import java.util.Map;

/** Reference from stage 1. Not started by App; active rules live in PulseTopology. */
@Deprecated
public final class EngagementConsumer implements Runnable {
    private final AppConfig config;

    public EngagementConsumer(AppConfig config) { this.config = config; }

    @Override
    public void run() {
        try (KafkaConsumer<String, String> consumer = KafkaSupport.consumer(config.bootstrapServers(), "engagement-detector");
             KafkaProducer<String, String> producer = KafkaSupport.producer(config.bootstrapServers())) {
            consumer.subscribe(List.of(KafkaSupport.POSTS_TOPIC));
            while (!Thread.currentThread().isInterrupted()) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
                for (ConsumerRecord<String, String> record : records) {
                    FacebookPostEvent post = Json.read(record.value(), FacebookPostEvent.class);
                    if (post.numeroReacoes() >= config.highEngagementReactions() ||
                            post.numeroComentarios() >= config.highEngagementComments()) {
                        AlertEvent alert = new AlertEvent(
                                "HIGH_ENGAGEMENT", post.postId(), post.pageId(),
                                "Post com alto engajamento",
                                Instant.now(), Map.of("numeroReacoes", post.numeroReacoes(), "comentarios", post.numeroComentarios())
                        );
                        producer.send(new ProducerRecord<>(KafkaSupport.ALERTS_TOPIC, post.postId(), Json.write(alert)));
                    }
                }
            }
        }
    }
}
