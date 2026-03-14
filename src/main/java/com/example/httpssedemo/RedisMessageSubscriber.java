package com.example.httpssedemo;

import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

@Component
public class RedisMessageSubscriber implements MessageListener {

    private final SseService sseService;

    public RedisMessageSubscriber(SseService sseService) {
        this.sseService = sseService;
    }

    @Override
    public void onMessage(Message message, byte[] pattern) {
        String channel = new String(message.getChannel(), StandardCharsets.UTF_8);
        String body = new String(message.getBody(), StandardCharsets.UTF_8);

        // Channel format: "sse:event:{sessionKey}"
        // We expect the channel to contain the sessionKey to identify the target user
        if (channel.startsWith("sse:event:")) {
            String sessionKey = channel.substring("sse:event:".length());

            // Parse body to get event name and data (simple format: "eventName:data")
            // In production, use JSON
            String[] parts = body.split(":", 2);
            if (parts.length == 2) {
                String eventName = parts[0];
                String eventData = parts[1];

                // Send to local emitter if it exists
                sseService.sendToLocalEmitter(sessionKey, eventName, eventData);
            }
        }
    }
}
