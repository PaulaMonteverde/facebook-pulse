package br.ufes.facebookpulse.model;

import java.time.Instant;

/** An individually identified occurrence, never reconstructed from summary counters. */
public record PrimitiveEvent(String eventId, String tipo, String classificacao, String pageId,
                             String postId, String mensagem, Instant detectadoEm, FacebookPostEvent post) {
    public static PrimitiveEvent newPost(FacebookPostEvent post) {
        return new PrimitiveEvent("NEW_POST:" + post.pageId() + ":" + post.postId(), "NEW_POST", "SIMPLES",
                post.pageId(), post.postId(), "Post detectado pela primeira vez (pode ser anterior ao monitoramento)",
                post.observadoEm(), post);
    }
}
