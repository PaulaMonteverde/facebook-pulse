package br.ufes.facebookpulse.model;

import java.time.Instant;

public record FacebookPostEvent(
        String postId,
        String fullname,
        String pageId,
        String titulo,
        String texto,
        String autor,
        int numeroReacoes,
        int numeroComentarios,
        String permalink,
        Instant criadoEm,
        Instant observadoEm
) {}
