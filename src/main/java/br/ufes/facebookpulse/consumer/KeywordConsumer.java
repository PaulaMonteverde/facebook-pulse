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
import java.util.Locale;
import java.util.Map;

/** Reference from stage 1. Not started by App; active rules live in PulseTopology. */
@Deprecated
public final class KeywordConsumer implements Runnable {
    private final AppConfig config;

    public KeywordConsumer(AppConfig config) { this.config = config; }

    @Override
    public void run() {
        try (KafkaConsumer<String, String> consumer = KafkaSupport.consumer(config.bootstrapServers(), "keyword-detector");
             KafkaProducer<String, String> producer = KafkaSupport.producer(config.bootstrapServers())) {
            consumer.subscribe(List.of(KafkaSupport.POSTS_TOPIC));
            while (!Thread.currentThread().isInterrupted()) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
                for (ConsumerRecord<String, String> record : records) {
                    FacebookPostEvent post = Json.read(record.value(), FacebookPostEvent.class);
                    String content = (post.titulo() + " " + post.texto()).toLowerCase(Locale.ROOT);
                    for (String keyword : config.keywords()) {
                        if (content.contains(keyword.toLowerCase(Locale.ROOT))) {
                            AlertEvent alert = new AlertEvent(
                                    "KEYWORD_DETECTED", post.postId(), post.pageId(),
                                    "Palavra-chave detectada: " + keyword,
                                    Instant.now(), Map.of("keyword", keyword, "titulo", post.titulo())
                            );
                            producer.send(new ProducerRecord<>(KafkaSupport.ALERTS_TOPIC, post.postId(), Json.write(alert)));
                        }
                    }
                }
            }
        }
    }
}
