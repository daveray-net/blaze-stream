package net.daveray.rest;

import io.lettuce.core.RedisClient;
import io.lettuce.core.pubsub.RedisPubSubListener;
import io.lettuce.core.pubsub.StatefulRedisPubSubConnection;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

@RestController
@CrossOrigin(origins = "*")
public class MarketStreamController {

    private final List<SseEmitter> emitters = new CopyOnWriteArrayList<>();
    private final RedisClient redisClient;
    private StatefulRedisPubSubConnection<String, String> pubSubConnection;

    @Value("${redis.channel:market-data}")
    private String redisChannel;

    // Pass the standard Lettuce RedisClient string directly from your application context
    public MarketStreamController(@Value("${redis.url:redis://localhost:6379}") String redisUrl) {
        // 1. Create a pure-Lettuce background network client handler
        this.redisClient = RedisClient.create(redisUrl);
        this.pubSubConnection = redisClient.connectPubSub();

        // 2. Intercept Flink's Lettuce channel messages live
        this.pubSubConnection.addListener(new RedisPubSubListener<String, String>() {
            @Override
            public void message(String channel, String message) {
                // Broadcast the stream data straight to every active UI tab session
                List<SseEmitter> deadEmitters = new ArrayList<>();
                for (SseEmitter emitter : emitters) {
                    try {
                        emitter.send(message, MediaType.APPLICATION_JSON);
                    } catch (IOException e) {
                        deadEmitters.add(emitter);
                    }
                }
                emitters.removeAll(deadEmitters);
            }

            @Override public void message(String pattern, String channel, String message) {}
            @Override public void subscribed(String channel, long count) {}
            @Override public void psubscribed(String pattern, long count) {}
            @Override public void unsubscribed(String channel, long count) {}
            @Override public void punsubscribed(String pattern, long count) {}
        });

        // 3. Command the background connector to monitor the streaming pipeline target channel
        this.pubSubConnection.async().subscribe("market-data");
    }

    @GetMapping(value = "/api/stream/market-data", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter streamMarketData() {
        SseEmitter emitter = new SseEmitter(1800000L); // 30 minute non-blocking session window
        this.emitters.add(emitter);

        emitter.onCompletion(() -> this.emitters.remove(emitter));
        emitter.onTimeout(() -> this.emitters.remove(emitter));
        emitter.onError((ex) -> this.emitters.remove(emitter));

        System.out.println(">>> Frontend context bound an active server-sent event channel link.");
        return emitter;
    }
}
