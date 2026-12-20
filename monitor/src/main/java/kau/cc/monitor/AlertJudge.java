// Created: 2026-12-21 04:21
package kau.cc.monitor;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/** 과열 경고 판정 (SPEC 3.4). 상태가 바뀔 때만 START/END를 돌려준다. */
public class AlertJudge {
    static final double RELEASE_GAP = 2.0;
    static final Map<String, Double> THRESHOLD = Map.of("CPU", 81.0, "GPU", 76.5, "MEM", 76.5);

    private static class State {
        boolean alerting;
        long lastTs;
    }

    private final Map<String, State> states = new ConcurrentHashMap<>(); // 키: 랙_PC_장치

    /** 재시작했을 때 DB에 남은 마지막 경고 상태를 되살린다. */
    void restore(String sensor, boolean alerting, long ts) {
        State state = states.computeIfAbsent(sensor, k -> new State());
        state.alerting = alerting;
        state.lastTs = ts;
    }

    /** @return "START", "END", 또는 상태가 그대로면 null */
    String judge(String sensor, String device, long ts, double temp) {
        State state = states.computeIfAbsent(sensor, k -> new State());
        synchronized (state) {
            if (ts <= state.lastTs) {
                return null; // 늦게 도착한 이전 측정값은 판정에 쓰지 않는다
            }
            state.lastTs = ts;
            double threshold = THRESHOLD.get(device);
            if (!state.alerting && temp >= threshold) {
                state.alerting = true;
                return "START";
            }
            if (state.alerting && temp < threshold - RELEASE_GAP) {
                state.alerting = false;
                return "END";
            }
            return null;
        }
    }
}
