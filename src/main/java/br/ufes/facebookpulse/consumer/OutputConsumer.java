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
    private final br.ufes.facebookpulse.web.DashboardServer dashboard;

    public OutputConsumer(AppConfig config, br.ufes.facebookpulse.web.DashboardServer dashboard) {
        this.config = config;
        this.dashboard = dashboard;
    }

    @Override
    public void run() {
        try (KafkaConsumer<String, String> consumer = KafkaSupport.consumer(config.bootstrapServers(), config.dashboardGroup())) {
            consumer.subscribe(List.of(KafkaSupport.PRIMITIVES_TOPIC, KafkaSupport.ALERTS_TOPIC, KafkaSupport.TRENDS_TOPIC), new org.apache.kafka.clients.consumer.ConsumerRebalanceListener() {
                @Override public void onPartitionsRevoked(java.util.Collection<org.apache.kafka.common.TopicPartition> partitions) { }
                @Override public void onPartitionsAssigned(java.util.Collection<org.apache.kafka.common.TopicPartition> partitions) {
                    consumer.seekToBeginning(partitions);
                }
            });
            while (!Thread.currentThread().isInterrupted()) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
                for (ConsumerRecord<String, String> record : records) {
                    dashboard.accept(record.topic(), record.value());
                    String icon = record.topic().equals(KafkaSupport.PRIMITIVES_TOPIC) ? "[SIMPLES]" : "[COMPLEXO]";
                    System.out.printf("%s topic=%s partition=%d offset=%d key=%s%n%s%n%n", icon, record.topic(), record.partition(), record.offset(), record.key(), record.value());
                }
            }
        } catch (org.apache.kafka.common.errors.InterruptException e) {
            Thread.currentThread().interrupt();
        }
    }
}
