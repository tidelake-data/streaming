package io.tidelake.streaming.silverbehavior.model;

import java.io.Serializable;
import java.time.Duration;

/**
 * 판정에 쓰는 기간. 잡의 설정이다.
 *
 * @param futureTolerance 발생 시각이 도착 시각보다 이만큼 넘게 앞서면 미래 시각이다
 * @param dedupPeriod 중복 판정 기간. 발생한 뒤 이 기간을 넘겨 도착한 이벤트는 지연이다
 * @param outOfOrderness 도착 순서가 어긋날 수 있는 폭. 중복 판정 상태를 이만큼 더 들고 있는다
 */
public record Limits(Duration futureTolerance, Duration dedupPeriod, Duration outOfOrderness)
    implements Serializable {}
