package br.ufes.facebookpulse.model;

import java.time.Instant;

/** First post detection from a snapshot and persistent identity state. */
public record NewPostEvent(String eventId, String tipo, String classificacao, String pageId,
                             String postId, String mensagem, Instant detectadoEm, FacebookPostEvent post) {
    public static NewPostEvent newPost(FacebookPostEvent post) {
        return new NewPostEvent("NEW_POST:" + post.pageId() + ":" + post.postId(), "NEW_POST", "COMPOSTO",
                post.pageId(), post.postId(), "Post detectado pela primeira vez (pode ser anterior ao monitoramento)",
                post.observadoEm(), post);
    }
}
