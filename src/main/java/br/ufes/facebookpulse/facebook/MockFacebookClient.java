package br.ufes.facebookpulse.facebook;

import br.ufes.facebookpulse.model.FacebookPostEvent;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public final class MockFacebookClient implements FacebookClient {
    private final Map<String, Integer> ticks = new HashMap<>();
    private final Map<String, Integer> comments = new HashMap<>();

    @Override
    public List<FacebookPostEvent> fetchNewPosts(String pageId, int limit) {
        int tick = ticks.merge(pageId, 1, Integer::sum);
        List<FacebookPostEvent> result = new ArrayList<>();
        Instant observed = Instant.now();

        // 5 posts contendo OpenAI -> permite disparar TRENDING_TOPIC rapidamente.
        for (int i = 1; i <= 5 && i <= limit; i++) {
            String id = pageId + "_mock-openai-" + i;
            int previous = comments.getOrDefault(id, i * 5);
            int current = previous + (tick == 2 && i <= 2 ? 70 : 3);
            comments.put(id, current);

            result.add(new FacebookPostEvent(
                    id,
                    id,
                    pageId,
                    "OpenAI discussion #" + i,
                    "Academic mock post about OpenAI and artificial intelligence.",
                    "mock_user_" + i,
                    i == 2 ? 650 : 100 + (tick * 10),
                    current,
                    "https://www.facebook.com/r/" + pageId + "/comments/" + id,
                    Instant.now().minusSeconds(60L * i),
                    observed.plusMillis(i)
            ));
        }

        return result;
    }
}
