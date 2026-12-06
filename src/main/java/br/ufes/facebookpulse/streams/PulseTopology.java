package br.ufes.facebookpulse.streams;

import br.ufes.facebookpulse.config.AppConfig;
import br.ufes.facebookpulse.kafka.KafkaSupport;
import br.ufes.facebookpulse.model.*;
import br.ufes.facebookpulse.util.Json;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.kstream.*;
import java.time.*;
import java.util.*;

/** Event time is observadoEm. All durable processing state belongs to Kafka Streams. */
public final class PulseTopology {
    public record Growth(FacebookPostEvent post, Instant start, Instant end, int delta) {}
    public record History(FacebookPostEvent latest, Growth growth) {}
    public record Occurrence(String postId, String pageId, Instant time) {}
    public record TrendState(Map<String, Occurrence> posts, Instant watermark, Instant lastAlert, boolean emit) {}
    public record BurstState(Map<String, String> posts, boolean emitted, boolean emit, Instant time) {}
    private PulseTopology() {}

    public static Topology build(AppConfig c) {
        StreamsBuilder b = new StreamsBuilder();
        var postSerde = new JsonSerde<>(FacebookPostEvent.class);
        var growthSerde = new JsonSerde<>(Growth.class);
        KStream<String, FacebookPostEvent> posts = b.stream(KafkaSupport.POSTS_TOPIC,
                Consumed.with(Serdes.String(), postSerde).withTimestampExtractor((record, partitionTime) -> {
                    var post = (FacebookPostEvent) record.value();
                    return post == null || post.observadoEm() == null ? Math.max(0, record.timestamp()) : post.observadoEm().toEpochMilli();
                }))
                .filter((k, p) -> valid(p))
                .selectKey((k, p) -> p.pageId() + "/" + p.postId());

        KStream<String, FacebookPostEvent> high = posts.filter((k, p) ->
                p.numeroReacoes() >= c.highEngagementReactions() || p.numeroComentarios() >= c.highEngagementComments());
        alerts(high.mapValues(p -> alert("HIGH_ENGAGEMENT", p, "Post com alto engajamento",
                Map.of("reacoes", p.numeroReacoes(), "comentarios", p.numeroComentarios()))));

        KStream<String, FacebookPostEvent> keywords = posts.flatMap((k, p) -> c.keywords().stream()
                .map(s -> s.toLowerCase(Locale.ROOT)).distinct()
                .filter(s -> (p.titulo() + " " + p.texto()).toLowerCase(Locale.ROOT).contains(s))
                .map(s -> KeyValue.pair(s, p)).toList());
        alerts(keywords.map((word, p) -> KeyValue.pair(p.postId(), alert("KEYWORD_DETECTED", p,
                "Palavra-chave detectada: " + word, Map.of("keyword", word)))));

        // Rolling event-time window, distinct posts, and a per-keyword cooldown survive restarts.
        keywords.groupByKey(Grouped.with(Serdes.String(), postSerde))
                .aggregate(() -> new TrendState(Map.of(), Instant.EPOCH, null, false),
                        (word, p, old) -> trend(old, p, c),
                        Materialized.with(Serdes.String(), new JsonSerde<>(TrendState.class)))
                .toStream().filter((word, state) -> state.emit())
                .mapValues((word, state) -> new TrendEvent("TRENDING_TOPIC", word, state.posts().size(),
                        (int)c.trendWindow().toMinutes(), state.posts().values().stream().map(Occurrence::postId).sorted().toList(),
                        state.posts().values().stream().map(Occurrence::pageId).distinct().sorted().toList(), state.watermark()))
                .mapValues(Json::write).to(KafkaSupport.TRENDS_TOPIC, Produced.with(Serdes.String(), Serdes.String()));

        KStream<String, Growth> growth = posts.groupByKey(Grouped.with(Serdes.String(), postSerde))
                .aggregate(() -> new History(null, null), (key, p, old) -> history(old, p, c),
                        Materialized.with(Serdes.String(), new JsonSerde<>(History.class)))
                .toStream().filter((k, h) -> h.growth() != null).mapValues(History::growth);
        alerts(growth.mapValues(g -> alert("RAPID_GROWTH", g.post(), "Post crescendo rapidamente", interval(g))));

        // New situation 1: two independent streams joined by post and identical observation time.
        alerts(growth.join(high, (g, p) -> g.end().equals(p.observadoEm()) ? alert("VIRAL_POST", p,
                        "Crescimento rápido com alto engajamento na mesma observação", interval(g)) : null,
                JoinWindows.ofTimeDifferenceWithNoGrace(c.rapidGrowthWindow()),
                StreamJoined.with(Serdes.String(), growthSerde, postSerde)).filter((k, v) -> v != null));

        // New situation 2: unique posts per page in a fixed time window. One alert per window.
        posts.groupBy((key, p) -> p.pageId(), Grouped.with(Serdes.String(), postSerde))
                .windowedBy(TimeWindows.ofSizeWithNoGrace(c.trendWindow()))
                .aggregate(() -> new BurstState(Map.of(), false, false, Instant.EPOCH), (page, p, old) -> {
                    Map<String, String> ids = new HashMap<>(old.posts()); ids.put(p.postId(), p.postId());
                    boolean emit = !old.emitted() && ids.size() >= c.trendMinPosts();
                    return new BurstState(ids, old.emitted() || emit, emit, p.observadoEm());
                }, Materialized.with(Serdes.String(), new JsonSerde<>(BurstState.class)))
                .toStream().filter((k, s) -> s.emit())
                .map((k, s) -> KeyValue.pair(k.key(), new AlertEvent("PAGE_ACTIVITY_BURST", "", k.key(),
                        "Concentração de publicações distintas na página", s.time(), Map.of("posts", s.posts().size(),
                        "inicio", Instant.ofEpochMilli(k.window().start()).toString(),
                        "fim", Instant.ofEpochMilli(k.window().end()).toString()))))
                .mapValues(Json::write).to(KafkaSupport.ALERTS_TOPIC, Produced.with(Serdes.String(), Serdes.String()));

        // New situation 3: Allen's strict overlaps: A.start < B.start < A.end < B.end.
        KStream<String, Growth> byPage = growth.selectKey((k, g) -> g.post().pageId())
                .repartition(Repartitioned.with(Serdes.String(), growthSerde));
        alerts(byPage.join(byPage, (a, d) -> overlaps(a, d) ? new AlertEvent("OVERLAPPING_GROWTH",
                        a.post().postId(), a.post().pageId(), "Dois posts com intervalos de crescimento sobrepostos (Allen)",
                        d.end(), Map.of("relacao", "overlaps", "postA", a.post().postId(), "postB", d.post().postId(),
                        "inicioA", a.start().toString(), "fimA", a.end().toString(),
                        "inicioB", d.start().toString(), "fimB", d.end().toString())) : null,
                JoinWindows.ofTimeDifferenceWithNoGrace(c.rapidGrowthWindow()),
                StreamJoined.with(Serdes.String(), growthSerde, growthSerde)).filter((k, v) -> v != null));
        return b.build();
    }

    static boolean valid(FacebookPostEvent p) {
        return p != null && p.postId() != null && !p.postId().isBlank() && p.pageId() != null
                && p.observadoEm() != null && p.observadoEm().toEpochMilli() >= 0
                && p.numeroComentarios() >= 0 && p.numeroReacoes() >= 0;
    }
    static History history(History old, FacebookPostEvent p, AppConfig c) {
        FacebookPostEvent prev = old.latest();
        if (prev != null && !p.observadoEm().isAfter(prev.observadoEm())) return new History(prev, null);
        Growth g = null;
        if (prev != null && Duration.between(prev.observadoEm(), p.observadoEm()).compareTo(c.rapidGrowthWindow()) <= 0
                && p.numeroComentarios() - prev.numeroComentarios() >= c.rapidGrowthComments())
            g = new Growth(p, prev.observadoEm(), p.observadoEm(), p.numeroComentarios() - prev.numeroComentarios());
        return new History(p, g);
    }
    static TrendState trend(TrendState old, FacebookPostEvent p, AppConfig c) {
        Instant now = p.observadoEm().isAfter(old.watermark()) ? p.observadoEm() : old.watermark();
        Instant cutoff = now.minus(c.trendWindow());
        Map<String, Occurrence> ids = new HashMap<>(old.posts());
        ids.entrySet().removeIf(e -> e.getValue().time().isBefore(cutoff));
        if (!p.observadoEm().isBefore(cutoff)) ids.putIfAbsent(p.pageId() + "/" + p.postId(), new Occurrence(p.postId(), p.pageId(), p.observadoEm()));
        boolean emit = ids.size() >= c.trendMinPosts() && (old.lastAlert() == null || !now.isBefore(old.lastAlert().plus(c.trendCooldown())));
        return new TrendState(ids, now, emit ? now : old.lastAlert(), emit);
    }
    public static boolean overlaps(Growth a, Growth b) {
        return !a.post().postId().equals(b.post().postId()) && a.start().isBefore(b.start())
                && b.start().isBefore(a.end()) && a.end().isBefore(b.end());
    }
    private static Map<String, Object> interval(Growth g) {
        return Map.of("crescimento", g.delta(), "inicio", g.start().toString(), "fim", g.end().toString());
    }
    private static AlertEvent alert(String type, FacebookPostEvent p, String message, Map<String, Object> details) {
        return new AlertEvent(type, p.postId(), p.pageId(), message, p.observadoEm(), details);
    }
    private static void alerts(KStream<String, AlertEvent> stream) {
        stream.mapValues(Json::write).to(KafkaSupport.ALERTS_TOPIC, Produced.with(Serdes.String(), Serdes.String()));
    }
}
