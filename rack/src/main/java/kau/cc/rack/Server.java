// Created: 2026-12-21 04:21
package kau.cc.rack;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.ThreadLocalRandom;

/** 2U 서버 1대: 실행 중인 태스크와 장치 3개의 온도를 가진다. */
public class Server {
    static final int MAX_TASKS = 10;
    static final double NOISE = 1.0;

    /** monitor로 보내는 측정값 1건. */
    public record Reading(String rack, String pc, long ts,
                          double cpu, double gpu, double mem, int tasks) {}

    /** 태스크 배정/중지 요청이 개수 조건에 맞지 않을 때. */
    public static class TaskLimitException extends RuntimeException {
        TaskLimitException(String message) {
            super(message);
        }
    }

    private final String rack;
    private final String pc;
    private final double[] curve = new double[Device.values().length]; // 흔들림이 없는 온도
    private final Deque<Long> taskEnds = new ArrayDeque<>();           // 태스크별 종료 시각, 먼저 배정된 순서
    private Reading last;

    Server(String rack, String pc) {
        this.rack = rack;
        this.pc = pc;
        for (Device d : Device.values()) {
            curve[d.ordinal()] = d.idle;
        }
    }

    /** 전부 배정하거나 하나도 배정하지 않는다. durationSec이 null이면 중지할 때까지 실행. */
    synchronized int assign(int count, Long durationSec) {
        long now = System.currentTimeMillis();
        removeExpired(now);
        int current = taskEnds.size();
        if (count > MAX_TASKS - current) {
            throw new TaskLimitException("%s %s: 현재 %d개 실행 중, %d개까지 추가 가능 (요청 %d개)"
                    .formatted(rack, pc, current, MAX_TASKS - current, count));
        }
        long end = durationSec == null ? Long.MAX_VALUE : now + durationSec * 1000;
        for (int i = 0; i < count; i++) {
            taskEnds.addLast(end);
        }
        return taskEnds.size();
    }

    /** 먼저 배정된 태스크부터 중지한다. count가 null이면 전부 중지. */
    synchronized int stop(Integer count) {
        removeExpired(System.currentTimeMillis());
        int n = count == null ? taskEnds.size() : count;
        if (n > taskEnds.size()) {
            throw new TaskLimitException("%s %s: 현재 %d개만 실행 중 (중지 요청 %d개)"
                    .formatted(rack, pc, taskEnds.size(), n));
        }
        for (int i = 0; i < n; i++) {
            taskEnds.removeFirst();
        }
        return taskEnds.size();
    }

    /** dt초만큼 온도를 진행시키고, 흔들림을 더한 측정값을 만든다. */
    synchronized Reading tick(long now, double dt) {
        removeExpired(now);
        int tasks = taskEnds.size();
        for (Device d : Device.values()) {
            int i = d.ordinal();
            curve[i] = d.step(curve[i], tasks, dt);
        }
        last = new Reading(rack, pc, now,
                measure(Device.CPU), measure(Device.GPU), measure(Device.MEM), tasks);
        return last;
    }

    synchronized Reading last() {
        return last;
    }

    private double measure(Device d) {
        double noisy = curve[d.ordinal()] + ThreadLocalRandom.current().nextDouble(-NOISE, NOISE);
        return Math.round(noisy * 100) / 100.0;
    }

    private void removeExpired(long now) {
        taskEnds.removeIf(end -> end <= now);
    }
}
