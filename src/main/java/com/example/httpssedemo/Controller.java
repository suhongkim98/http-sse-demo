package com.example.httpssedemo;

import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

@RestController
public class Controller {

    private final SseService sseService;

    public Controller(SseService sseService) {
        this.sseService = sseService;
    }

    @GetMapping(value = "/api/sse/subscribe", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public ResponseEntity<SseEmitter> subscribe(@RequestParam String sessionKey,
                                                @RequestHeader(value = "Last-Event-ID", required = false, defaultValue = "") String lastEventId) {
        try {
            return ResponseEntity.ok(sseService.subscribe(sessionKey, lastEventId));
        } catch (IllegalArgumentException e) {
            return ResponseEntity.status(403).build();
        } catch (Exception e) {
            throw e;
        }
    }

    @GetMapping("/api/sse/expire")
    public ResponseEntity<String> expireSession(@RequestParam String sessionKey) {
        // Now this publishes to Redis, so it works even if the user is connected to another server
        sseService.expireSession(sessionKey);
        return ResponseEntity.ok("Session expiration event published.");
    }

    @GetMapping("/api/sse/send")
    public ResponseEntity<String> sendEvent(@RequestParam String sessionKey, @RequestParam String message) {
        // Now this publishes to Redis
        sseService.publishEvent(sessionKey, "message", message);
        return ResponseEntity.ok("Message published.");
    }
}

