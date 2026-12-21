package io.tidelake.streaming.goldbehavior.model;

import java.io.Serializable;
import java.time.Duration;

/**
 * 집계에 쓰는 기간. 잡의 설정이다.
 *
 * @param window 구간의 길이
 * @param lateness 늦은 이벤트 허용 기간. 구간이 끝난 뒤 이 기간까지 그 구간의 상태를 들고 있는다. silver의 판정 기간과 같아야 한다
 * @param sessionRetention 세션 보존 기간. 마지막 이벤트가 도착한 뒤 이 기간까지 그 세션의 상태를 들고 있는다
 * @param sessionMemory 끝난 세션의 번호를 기억하는 기간. 상태를 지운 뒤 이 기간 안에 같은 번호로 온 이벤트는 집계에 넣지 않는다
 * @param outOfOrderness 도착 순서가 어긋날 수 있는 폭. 상태를 이만큼 더 들고 있는다
 */
public record Limits(
    Duration window,
    Duration lateness,
    Duration sessionRetention,
    Duration sessionMemory,
    Duration outOfOrderness)
    implements Serializable {}
