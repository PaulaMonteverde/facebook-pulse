package br.ufes.facebookpulse.model;

import java.time.Instant;
import java.util.List;

public record TrendEvent(
        String tipo,
        String keyword,
        int quantidadePosts,
        int periodoMinutos,
        List<String> postIds,
        List<String> pageIds,
        Instant detectadoEm
) {
    @com.fasterxml.jackson.annotation.JsonProperty("classificacao")
    public String classificacao() { return "COMPOSTO"; }
}
