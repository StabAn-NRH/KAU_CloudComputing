// Created: 2026-12-21 04:21
package kau.cc.rack;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** 태스크 배정/중지와 현재 상태 조회. */
@RestController
public class RackController {
    public record AssignRequest(String pc, int count, Long durationSec) {}

    public record Status(String rack, long intervalMs, long sent, long failed, List<Server.Reading> servers) {}

    private final Rack rack;

    RackController(Rack rack) {
        this.rack = rack;
    }

    @PostMapping("/tasks")
    Map<String, Object> assign(@RequestBody AssignRequest request) {
        requirePositive("count", request.count());
        if (request.durationSec() != null) {
            requirePositive("durationSec", request.durationSec());
        }
        int tasks = find(request.pc()).assign(request.count(), request.durationSec());
        return Map.of("rack", rack.id, "pc", request.pc(), "tasks", tasks);
    }

    /** count를 생략하면 전부 중지한다. */
    @DeleteMapping("/tasks")
    Map<String, Object> stop(@RequestParam String pc, @RequestParam(required = false) Integer count) {
        if (count != null) {
            requirePositive("count", count);
        }
        return Map.of("rack", rack.id, "pc", pc, "tasks", find(pc).stop(count));
    }

    @GetMapping("/status")
    Status status() {
        List<Server.Reading> readings = rack.servers().stream()
                .map(Server::last).filter(Objects::nonNull).toList();
        return new Status(rack.id, rack.intervalMs, rack.sent.get(), rack.failed.get(), readings);
    }

    private Server find(String pc) {
        Server server = rack.server(pc);
        if (server == null) {
            throw new IllegalArgumentException("없는 서버: " + pc);
        }
        return server;
    }

    private static void requirePositive(String name, long value) {
        if (value < 1 || value > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(name + "은(는) 1 이상이어야 함: " + value);
        }
    }

    @ExceptionHandler(Server.TaskLimitException.class)
    ResponseEntity<Map<String, String>> limit(Server.TaskLimitException e) {
        return ResponseEntity.status(HttpStatus.CONFLICT).body(Map.of("error", e.getMessage()));
    }

    @ExceptionHandler(IllegalArgumentException.class)
    ResponseEntity<Map<String, String>> badRequest(IllegalArgumentException e) {
        return ResponseEntity.badRequest().body(Map.of("error", e.getMessage()));
    }
}
