package br.ufes.facebookpulse;

import br.ufes.facebookpulse.config.AppConfig;
import br.ufes.facebookpulse.consumer.*;
import br.ufes.facebookpulse.producer.FacebookProducer;
import br.ufes.facebookpulse.facebook.MockFacebookClient;
import br.ufes.facebookpulse.facebook.FacebookClient;
import br.ufes.facebookpulse.facebook.FacebookGraphClient;

import java.util.ArrayList;
import java.util.List;

public final class App {
    public static void main(String[] args) throws InterruptedException {
        AppConfig config = AppConfig.fromEnv();
        FacebookClient facebookClient = switch (config.facebookMode().toLowerCase()) {
            case "graph" -> new FacebookGraphClient(config.facebookPageId(), config.facebookPageAccessToken(), config.facebookGraphVersion());
            case "mock" -> new MockFacebookClient();
            default -> throw new IllegalArgumentException("FACEBOOK_MODE deve ser 'mock' ou 'graph'.");
        };

        System.out.println("=== FacebookPulse ===");
        System.out.println("Kafka: " + config.bootstrapServers());
        System.out.println("Facebook mode: " + config.facebookMode());
        System.out.println("Páginas: " + config.pageIds());
        System.out.println("Keywords: " + config.keywords());
        System.out.println();

        List<Thread> threads = new ArrayList<>();
        threads.add(start("facebook-producer", new FacebookProducer(config, facebookClient)));
        threads.add(start("keyword-consumer", new KeywordConsumer(config)));
        threads.add(start("engagement-consumer", new EngagementConsumer(config)));
        threads.add(start("growth-consumer", new GrowthConsumer(config)));
        threads.add(start("trend-consumer", new TrendDetectorConsumer(config)));
        threads.add(start("output-consumer", new OutputConsumer(config)));

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Encerrando FacebookPulse...");
            threads.forEach(Thread::interrupt);
        }));

        threads.get(0).join();
    }

    private static Thread start(String name, Runnable runnable) {
        Thread thread = new Thread(runnable, name);
        thread.start();
        return thread;
    }
}
