
package com.skypulse.flume;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flume.Context;
import org.apache.flume.Event;
import org.apache.flume.interceptor.Interceptor;

import java.util.List;

public class EventClassifierInterceptor implements Interceptor {

    private static final ObjectMapper mapper = new ObjectMapper();

    @Override
    public void initialize() {
    }

    @Override
    public Event intercept(Event event) {
        try {
            JsonNode root = mapper.readTree(event.getBody());

            String eventType = "ignore";

            String kind = root.path("kind").asText();

            if ("commit".equals(kind)) {
                JsonNode commit = root.path("commit");

                String collection =
                    commit.path("collection").asText();

                JsonNode record = commit.path("record");

                switch (collection) {
                    case "app.bsky.feed.post":
                        if (record.has("reply")) {
                            eventType = "replies";
                        } else {
                            eventType = "posts";
                        }
                        break;

                    case "app.bsky.feed.like":
                        eventType = "likes";
                        break;

                    case "app.bsky.feed.repost":
                        eventType = "reposts";
                        break;

                    default:
                        eventType = "ignore";
                }
            }

            event.getHeaders().put("eventType", eventType);

        } catch (Exception e) {
            event.getHeaders().put("eventType", "ignore");
        }

        return event;
    }

    @Override
    public List<Event> intercept(List<Event> events) {
        for (Event event : events) {
            intercept(event);
        }
        return events;
    }

    @Override
    public void close() {
    }

    public static class Builder implements Interceptor.Builder {

        @Override
        public Interceptor build() {
            return new EventClassifierInterceptor();
        }

        @Override
        public void configure(Context context) {
        }
    }
}

