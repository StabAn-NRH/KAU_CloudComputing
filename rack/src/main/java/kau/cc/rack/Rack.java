// Created: 2026-12-21 04:21
package kau.cc.rack;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/** 서버 12대를 주기마다 진행시키고, 서버마다 요청 1개로 monitor에 온도를 보낸다. */
@Component
public class Rack {
    private static final Logger log = LoggerFactory.getLogger(Rack.class);

    final String id;
    final long intervalMs;
    final AtomicLong sent = new AtomicLong();
    final AtomicLong failed = new AtomicLong();

    private final URI readingsUri;
    private final ObjectMapper json;
    private final Map<String, Server> servers = new LinkedHashMap<>();
    private final HttpClient http = HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(2))
            .build();
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
    private long lastTickNanos;

    Rack(@Value("${rack.id}") String id,
         @Value("${rack.server-count}") int serverCount,
         @Value("${rack.interval-ms}") long intervalMs,
         @Value("${rack.monitor-url}") String monitorUrl,
         ObjectMapper json) {
        this.id = id;
        this.intervalMs = intervalMs;
        this.readingsUri = URI.create(monitorUrl + "/readings");
        this.json = json;
        for (int i = 1; i <= serverCount; i++) {
            String pc = "PC%02d".formatted(i);
            servers.put(pc, new Server(id, pc));
        }
    }

    @PostConstruct
    void start() {
        lastTickNanos = System.nanoTime();
        timer.scheduleAtFixedRate(this::tick, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
        log.info("{} 시작: 서버 {}대, 전송 주기 {}ms", id, servers.size(), intervalMs);
    }

    @PreDestroy
    void stop() {
        timer.shutdownNow();
    }

    Collection<Server> servers() {
        return servers.values();
    }

    Server server(String pc) {
        return servers.get(pc);
    }

    private void tick() {
        try {
            long nanos = System.nanoTime();
            double dt = (nanos - lastTickNanos) / 1e9; // 실제로 지난 시간을 써서 타이머가 밀려도 곡선이 같다
            lastTickNanos = nanos;
            long now = System.currentTimeMillis();
            for (Server s : servers.values()) {
                send(s.tick(now, dt));
            }
        } catch (Exception e) {
            log.error("tick 실패", e); // 예외가 밖으로 나가면 타이머가 멈추므로 여기서 잡는다
        }
    }

    /** 응답을 기다리지 않고 보낸다. 실패한 측정값은 다시 보내지 않고 개수만 센다. */
    private void send(Server.Reading reading) throws JsonProcessingException {
        HttpRequest request = HttpRequest.newBuilder(readingsUri)
                .header("Content-Type", "application/json")
                .timeout(Duration.ofSeconds(5))
                .POST(HttpRequest.BodyPublishers.ofString(json.writeValueAsString(reading)))
                .build();
        http.sendAsync(request, HttpResponse.BodyHandlers.discarding()).whenComplete((response, error) -> {
            if (error == null && response.statusCode() / 100 == 2) {
                sent.incrementAndGet();
            } else if (failed.getAndIncrement() % 100 == 0) {
                log.warn("전송 실패 (누적 {}건): {}", failed.get(),
                        error != null ? error.toString() : "HTTP " + response.statusCode());
            }
        });
    }
}
