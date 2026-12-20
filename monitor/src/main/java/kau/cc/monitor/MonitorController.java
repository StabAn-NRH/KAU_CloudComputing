// Created: 2026-12-21 04:21
package kau.cc.monitor;

import java.util.List;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

/** 온도 수신과 온도·경고·통계 조회. */
@RestController
public class MonitorController {
    private static final long MAX_MILLIS = 9_999_999_999_999L; // 13자리

    private final Store store;

    MonitorController(Store store) {
        this.store = store;
    }

    @PostMapping("/readings")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    void receive(@RequestBody Store.Reading reading) throws Exception {
        check("rack", reading.rack(), "R\\d{2}");
        check("pc", reading.pc(), "PC\\d{2}");
        checkMillis(reading.ts());
        store.save(reading);
    }

    /** from/to(밀리초) 또는 lastSec(최근 N초)으로 구간을 정한다. */
    @GetMapping("/temps")
    List<Store.Temp> temps(@RequestParam String rack, @RequestParam String pc, @RequestParam String device,
                           @RequestParam(required = false) Long from, @RequestParam(required = false) Long to,
                           @RequestParam(required = false) Long lastSec) {
        check("rack", rack, "R\\d{2}");
        check("pc", pc, "PC\\d{2}");
        check("device", device, "CPU|GPU|MEM");
        if (lastSec != null) {
            if (from != null || to != null) {
                throw new IllegalArgumentException("lastSec은 from/to와 함께 쓸 수 없음");
            }
            to = System.currentTimeMillis();
            from = to - lastSec * 1000;
        } else if (from == null || to == null) {
            throw new IllegalArgumentException("from과 to, 또는 lastSec이 필요함");
        }
        checkMillis(from);
        checkMillis(to);
        return store.temps(rack, pc, device, from, to);
    }

    @GetMapping("/alerts")
    List<Store.Alert> alerts(@RequestParam(required = false) String rack,
                             @RequestParam(required = false) String pc) {
        if (rack != null) {
            check("rack", rack, "R\\d{2}");
        }
        if (pc != null) {
            check("pc", pc, "PC\\d{2}");
            if (rack == null) {
                throw new IllegalArgumentException("pc를 지정하려면 rack도 필요함");
            }
        }
        return store.alerts(rack, pc);
    }

    @GetMapping("/stats")
    Map<String, Object> stats() throws Exception {
        return store.stats();
    }

    private static void check(String name, String value, String pattern) {
        if (value == null || !value.matches(pattern)) {
            throw new IllegalArgumentException("잘못된 " + name + ": " + value);
        }
    }

    private static void checkMillis(long ts) {
        if (ts < 0 || ts > MAX_MILLIS) {
            throw new IllegalArgumentException("잘못된 시각: " + ts);
        }
    }

    @ExceptionHandler(IllegalArgumentException.class)
    ResponseEntity<Map<String, String>> badRequest(IllegalArgumentException e) {
        return ResponseEntity.badRequest().body(Map.of("error", e.getMessage()));
    }
}
