package br.ufes.facebookpulse.model;

import java.time.Instant;
import java.util.Map;

public record AlertEvent(
        String tipo,
        String postId,
        String pageId,
        String mensagem,
        Instant detectadoEm,
        Map<String, Object> detalhes
) {
    @com.fasterxml.jackson.annotation.JsonProperty("classificacao")
    public String classificacao() { return "COMPLEXO"; }
}
