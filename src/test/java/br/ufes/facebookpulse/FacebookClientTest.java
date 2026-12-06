package br.ufes.facebookpulse;
import br.ufes.facebookpulse.facebook.*;
import br.ufes.facebookpulse.util.Json;
import org.junit.jupiter.api.Test;
import java.time.Instant;
import static org.junit.jupiter.api.Assertions.*;
class FacebookClientTest {
 @Test void parsesFacebookCountsAndTimestamp() throws Exception {
  var tree=Json.mapper().readTree("""
   {"data":[{"id":"123_456","message":"OpenAI novidades","created_time":"2026-10-04T20:00:00+0000",
   "reactions":{"summary":{"total_count":650}},"comments":{"summary":{"total_count":12}}}]}
   """);
  var post=FacebookGraphClient.parsePosts(tree,"123",Instant.EPOCH).get(0);
  assertEquals(650,post.numeroReacoes()); assertEquals(12,post.numeroComentarios());
  assertEquals(Instant.parse("2026-10-04T20:00:00Z"),post.criadoEm());
  assertEquals("123",post.pageId()); assertTrue(post.texto().contains("OpenAI"));
 }
 @Test void missingCountsAreNotZero() throws Exception {
  var tree=Json.mapper().readTree("{\"data\":[{\"id\":\"123_456\"}]}");
  assertThrows(IllegalArgumentException.class,()->FacebookGraphClient.parsePosts(tree,"123",Instant.EPOCH));
 }
 @Test void mockHasDistinctPostsAndGrowthOnSecondPoll() {
  var client=new MockFacebookClient(); var first=client.fetchNewPosts("123",25); var next=client.fetchNewPosts("123",25);
  assertEquals(5,first.stream().map(p->p.postId()).distinct().count());
  assertEquals(70,next.get(0).numeroComentarios()-first.get(0).numeroComentarios());
  assertEquals(650,first.get(1).numeroReacoes());
 }
 @Test void mockPagesHaveIndependentObservationCycles() {
  var client=new MockFacebookClient();
  var a=client.fetchNewPosts("a",25);var b=client.fetchNewPosts("b",25);
  assertEquals(a.get(0).numeroComentarios(),b.get(0).numeroComentarios());
  assertEquals(70,client.fetchNewPosts("a",25).get(0).numeroComentarios()-a.get(0).numeroComentarios());
  assertEquals(70,client.fetchNewPosts("b",25).get(0).numeroComentarios()-b.get(0).numeroComentarios());
 }
 @Test void failsEarlyWithoutCredentials() {
  assertThrows(IllegalArgumentException.class,()->new FacebookGraphClient("","","v24.0"));
 }
}
