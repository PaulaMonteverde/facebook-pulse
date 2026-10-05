package br.ufes.facebookpulse.facebook;

import br.ufes.facebookpulse.model.FacebookPostEvent;
import java.util.List;

public interface FacebookClient {
    List<FacebookPostEvent> fetchNewPosts(String pageId, int limit) throws Exception;
}
