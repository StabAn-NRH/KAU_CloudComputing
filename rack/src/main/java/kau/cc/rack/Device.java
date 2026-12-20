// Created: 2026-12-21 04:21
package kau.cc.rack;

/** 장치별 온도 특성 (SPEC 3.1). */
public enum Device {
    CPU(40, 10, 20, 90),
    GPU(35, 35, 45, 85),
    MEM(40, 8, 90, 85);

    final double idle;      // 태스크가 없을 때 온도
    final double perTask;   // 태스크 1개당 최종 상승폭
    final double tau;       // 시간상수(초)
    final double max;       // 곡선의 상한

    Device(double idle, double perTask, double tau, double max) {
        this.idle = idle;
        this.perTask = perTask;
        this.tau = tau;
        this.max = max;
    }

    double target(int tasks) {
        return Math.min(idle + tasks * perTask, max);
    }

    /** 현재 온도 t가 dt초 동안 목표 온도로 다가간 결과 (1차 지수 곡선). */
    double step(double t, int tasks, double dt) {
        return t + (target(tasks) - t) * (1 - Math.exp(-dt / tau));
    }
}
