package br.ufes.facebookpulse.consumer;

import br.ufes.facebookpulse.config.AppConfig;
import br.ufes.facebookpulse.kafka.KafkaSupport;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;

import java.time.Duration;
import java.util.List;

public final class OutputConsumer implements Runnable {
    private final AppConfig config;

    public OutputConsumer(AppConfig config) { this.config = config; }

    @Override
    public void run() {
        try (KafkaConsumer<String, String> consumer = KafkaSupport.consumer(config.bootstrapServers(), "console-output")) {
            consumer.subscribe(List.of(KafkaSupport.ALERTS_TOPIC, KafkaSupport.TRENDS_TOPIC));
            while (!Thread.currentThread().isInterrupted()) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
                for (ConsumerRecord<String, String> record : records) {
                    String icon = record.topic().equals(KafkaSupport.TRENDS_TOPIC) ? "[TREND]" : "[ALERTA]";
                    System.out.printf("%s topic=%s key=%s%n%s%n%n", icon, record.topic(), record.key(), record.value());
                }
            }
        }
    }
}
