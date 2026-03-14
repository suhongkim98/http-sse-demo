package com.example.httpssedemo.config;

import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Configuration;
import redis.embedded.RedisServer;

import javax.net.ServerSocketFactory;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.concurrent.atomic.AtomicReference;

@Configuration
@RequiredArgsConstructor
@Slf4j
public class EmbeddedRedisConfig {

    private static AtomicReference<RedisServer> redisServer = new AtomicReference<>(null);

    @PostConstruct
    public void redisServer() throws IOException {
        if (redisServer.compareAndSet(null, RedisServer.newRedisServer()
                .port(6379)
                .setting("maxmemory 128mb")
                .build())) {
            if (isPortAvailable(6379)) {
                redisServer.get().start();

                log.info("Local redis server started on port {}", 6379);

                Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                    try {
                        redisServer.get().stop();
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    }
                }));
            } else {
                log.info("Local redis server have already started on port {}", 6379);
            }
        }
    }

    private boolean isPortAvailable(int port) {
        try {
            ServerSocket serverSocket = ServerSocketFactory.getDefault().createServerSocket(port, 1, InetAddress.getByName("localhost"));
            serverSocket.close();
            return true;
        } catch (Exception var3) {
            return false;
        }
    }
}