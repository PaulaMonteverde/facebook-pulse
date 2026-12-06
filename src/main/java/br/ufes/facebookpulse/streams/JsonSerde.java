package br.ufes.facebookpulse.streams;

import br.ufes.facebookpulse.util.Json;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;

public final class JsonSerde<T> implements Serde<T> {
    private final Class<T> type;
    public JsonSerde(Class<T> type) { this.type = type; }
    public Serializer<T> serializer() { return (topic, value) -> value == null ? null : Json.write(value).getBytes(java.nio.charset.StandardCharsets.UTF_8); }
    public Deserializer<T> deserializer() { return (topic, bytes) -> bytes == null ? null : Json.read(new String(bytes, java.nio.charset.StandardCharsets.UTF_8), type); }
}
