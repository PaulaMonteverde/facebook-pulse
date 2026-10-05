package br.ufes.facebookpulse.facebook;

import br.ufes.facebookpulse.model.FacebookPostEvent;
import br.ufes.facebookpulse.util.Json;
import com.fasterxml.jackson.databind.JsonNode;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.time.*;
import java.time.format.DateTimeFormatter;
import java.util.*;

/** Reads published posts from a Page administered by the token owner. */
public final class FacebookGraphClient implements FacebookClient {
    private final String pageId, token, version;
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(15)).build();
    public FacebookGraphClient(String pageId, String token, String version) {
        if (pageId == null || !pageId.matches("[0-9]+"))
            throw new IllegalArgumentException("Preencha FACEBOOK_PAGE_ID com o ID numérico da Página.");
        if (token == null || token.isBlank())
            throw new IllegalArgumentException("Preencha FACEBOOK_PAGE_ACCESS_TOKEN com um token de Página.");
        if (!version.matches("v[0-9]+\\.[0-9]+"))
            throw new IllegalArgumentException("FACEBOOK_GRAPH_VERSION deve ter formato v24.0.");
        this.pageId=pageId; this.token=token; this.version=version;
    }
    @Override public List<FacebookPostEvent> fetchNewPosts(String requestedPage, int limit) throws Exception {
        if (!pageId.equals(requestedPage)) throw new IllegalArgumentException("Página diferente da configurada.");
        String fields = "id,message,created_time,permalink_url,reactions.limit(0).summary(true),comments.limit(0).summary(true)";
        URI uri=URI.create("https://graph.facebook.com/"+version+"/"+pageId+"/posts?fields="+
            URLEncoder.encode(fields,StandardCharsets.UTF_8)+"&limit="+Math.max(1,Math.min(limit,100)));
        HttpRequest request=HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(30))
            .header("Authorization","Bearer "+token).GET().build();
        HttpResponse<String> response=http.send(request,HttpResponse.BodyHandlers.ofString());
        JsonNode body;
        try { body=Json.mapper().readTree(response.body()); }
        catch (Exception e) { throw new IllegalStateException("Facebook retornou conteúdo inválido. HTTP "+response.statusCode()); }
        if (response.statusCode()!=200 || body.has("error")) {
            int code=body.path("error").path("code").asInt();
            // Avoid echoing server messages, request URLs or tokens into logs.
            String help = code==190 ? "Token inválido ou expirado: gere um novo token de Página." :
                (code==10 || code==200) ? "Verifique as permissões de leitura, seu acesso à Página e o acesso do aplicativo." :
                (response.statusCode()==429 || code==4 || code==17) ? "Limite da API: aumente FACEBOOK_POLL_SECONDS." :
                "Verifique ID da Página, versão da API e permissões.";
            throw new IllegalStateException("Facebook HTTP "+response.statusCode()+", código "+code+". "+help);
        }
        return parsePosts(body,pageId,Instant.now());
    }
    public static List<FacebookPostEvent> parsePosts(JsonNode body,String pageId,Instant observedAt) {
        if (!body.path("data").isArray()) throw new IllegalArgumentException("Resposta sem lista data.");
        List<FacebookPostEvent> result=new ArrayList<>();
        for (JsonNode post:body.path("data")) {
            String id=post.path("id").asText();
            if (id.isBlank()) throw new IllegalArgumentException("Post sem id.");
            String message=post.path("message").asText("");
            // Missing counts are not silently interpreted as zero.
            int reactions=count(post,"reactions"), comments=count(post,"comments");
            String date=post.path("created_time").asText();
            Instant created;
            try { created=Instant.parse(date); }
            catch (Exception e) { created=OffsetDateTime.parse(date,DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ssZ")).toInstant(); }
            result.add(new FacebookPostEvent(id,id,pageId,"",message,pageId,reactions,comments,
                post.path("permalink_url").asText("https://www.facebook.com/"+id),created,observedAt));
        }
        return result;
    }
    private static int count(JsonNode post,String field) {
        JsonNode total=post.path(field).path("summary").path("total_count");
        if (!total.canConvertToInt()) throw new IllegalArgumentException("Contagem de "+field+" ausente. Verifique as permissões da Página.");
        return total.asInt();
    }
}
