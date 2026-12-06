package br.ufes.facebookpulse.producer;

import br.ufes.facebookpulse.config.AppConfig;
import br.ufes.facebookpulse.kafka.KafkaSupport;
import br.ufes.facebookpulse.model.FacebookPostEvent;
import br.ufes.facebookpulse.facebook.FacebookClient;
import br.ufes.facebookpulse.util.Json;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.util.List;

public final class FacebookProducer implements Runnable {
    private final AppConfig config;
    private final FacebookClient facebookClient;

    public FacebookProducer(AppConfig config, FacebookClient facebookClient) {
        this.config = config;
        this.facebookClient = facebookClient;
    }

    @Override
    public void run() {
        try (KafkaProducer<String, String> producer = KafkaSupport.producer(config.bootstrapServers())) {
            while (!Thread.currentThread().isInterrupted()) {
                for (String pageId : config.pageIds()) {
                    try {
                        List<FacebookPostEvent> posts = facebookClient.fetchNewPosts(pageId, config.facebookLimit());
                        for (FacebookPostEvent post : posts) {
                            var metadata = producer.send(new ProducerRecord<>(KafkaSupport.POSTS_TOPIC, post.pageId(), Json.write(post))).get();
                            System.out.printf("[PRODUCER %s] page=%s partition=%d offset=%d%n",
                                    config.instanceId(), pageId, metadata.partition(), metadata.offset());
                        }
                        producer.flush();
                        System.out.printf("[PRODUCER] Página %s -> %d posts publicados em %s%n",
                                pageId, posts.size(), KafkaSupport.POSTS_TOPIC);
                    } catch (Exception e) {
                        System.err.printf("[PRODUCER] Erro consultando Página %s: %s%n", pageId, e.getMessage());
                    }
                }
                Thread.sleep(config.pollInterval().toMillis());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
