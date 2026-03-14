package com.example.httpssedemo;

import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Lazy;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.stereotype.Service;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Slf4j
@Service
public class SseService {

    private final Map<String, SseEmitter> emitters = new ConcurrentHashMap<>();
    private final Map<String, Integer> sessionConnCount = new HashMap<>();

    private final RedisTemplate<String, Object> redisTemplate;
    private final RedisMessageListenerContainer redisMessageListenerContainer;
    private final RedisMessageSubscriber redisMessageSubscriber;

    public SseService(RedisTemplate<String, Object> redisTemplate,
                      RedisMessageListenerContainer redisMessageListenerContainer,
                      @Lazy RedisMessageSubscriber redisMessageSubscriber) {
        this.redisTemplate = redisTemplate;
        this.redisMessageListenerContainer = redisMessageListenerContainer;
        this.redisMessageSubscriber = redisMessageSubscriber;
    }

    public boolean validateSession(String sessionKey) {
        return sessionKey != null && sessionKey.startsWith("valid");
    }

    public SseEmitter subscribe(String sessionKey, String lastEventId) {
        if (!validateSession(sessionKey)) {
            log.info("유효하지 않는 세션");
            throw new IllegalArgumentException("Invalid Session");
        }

        // 커넥션 연결 후 타임아웃 시간 설정, 120초
        SseEmitter emitter = new SseEmitter(120_000L);
        emitters.put(sessionKey, emitter);

        // Subscribe to Redis channel for this session
        ChannelTopic topic = new ChannelTopic("sse:event:" + sessionKey);
        redisMessageListenerContainer.addMessageListener(redisMessageSubscriber, topic);

        emitter.onTimeout(() -> {
            log.info("서버에서 지정한 타임아웃 시간 도달");
            emitter.complete();
        });

        emitter.onError((e) -> {
            log.info(e.getMessage());
            emitter.complete();
        });

        // onCompletion은 complete() 호출 시, 혹은 타임아웃/에러 후 완료 시 호출됨
        emitter.onCompletion(() -> {
            log.info("커넥션 emitter cleanup 처리, sessionKey 커넥션 정보 삭제");
            emitters.remove(sessionKey);
            redisMessageListenerContainer.removeMessageListener(redisMessageSubscriber, topic);
        });

        try {
            emitter.send(SseEmitter.event()
                    .reconnectTime(100L) // retry 항목 - 재연결 시도 간격 임의 설정 (0.1초)
                    .id(String.valueOf(System.currentTimeMillis())) // ID 설정
                    .name("connect")
                    .data("세션 검증 성공 후 커넥션 연결됨 for session: " + sessionKey));

            // 연결 시 이전에 보낸 Last-Event-ID가 담겨서 온다면 유실된 데이터 전송 로직 필요 (여기서는 로그만 출력)
            if (!lastEventId.isEmpty()) {
                log.info("Last-Event-ID(SSE 표준) received: {}", lastEventId);
                // TODO: 저장소에서 lastEventId 이후의 이벤트를 조회하여 재전송하는 로직 구현
            }
        } catch (IOException e) {
            emitter.complete();
        }
        return emitter;
    }

    // This method is called by the Controller (or other services) to publish an event
    // It publishes to Redis so that ANY server instance holding the connection can send it.
    public void publishEvent(String sessionKey, String eventName, String data) {
        // TODO : 데이터 유실 재전송 로직 구현할 경우 Redis에 세션키별 히스토리에 적재하고 거기서 꺼내 발송하는 형태로 로직 수정이 필요함
        // Simple serialization: "eventName:data"
        String message = eventName + ":" + data;
        redisTemplate.convertAndSend("sse:event:" + sessionKey, message);
    }

    // This method is called by RedisMessageSubscriber when a message is received from Redis
    public void sendToLocalEmitter(String sessionKey, String eventName, String data) {
        SseEmitter emitter = emitters.get(sessionKey);
        if (emitter != null) {
            try {
                emitter.send(SseEmitter.event()
                        .name(eventName)
                        .id(String.valueOf(System.currentTimeMillis())) // 이벤트 ID 생성
                        .data(data));

                // If it's a session expiration event, we might want to close the connection
                if ("session_expired".equals(eventName)) {
                    emitter.complete();
                    emitters.remove(sessionKey);
                }
            } catch (IOException e) {
                emitters.remove(sessionKey);
            }
        }
    }

    public void expireSession(String sessionKey) {
        publishEvent(sessionKey, "session_expired", "Your session has expired.");
    }
}
