package io.tidelake.streaming.goldbehavior.rule;

import io.tidelake.streaming.goldbehavior.model.Limits;
import io.tidelake.streaming.goldbehavior.model.OrderChange;
import io.tidelake.streaming.goldbehavior.model.OrderState;
import io.tidelake.streaming.goldbehavior.model.Units;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/** 주문 레코드의 ± 몫(ENRICH-R5). 같은 주문의 레코드는 source_lsn으로 순서를 가린다. */
public final class OrderFacts {
  private static final String DELETE = "d";
  private static final String CANCELLED = "CANCELLED";

  private OrderFacts() {}

  /**
   * 레코드 하나를 반영한 결과.
   *
   * @param next 주문마다 기억할 값
   * @param deltas 시각마다 더할 몫. 앞서 든 몫을 빼는 것과 새로 드는 몫이 합쳐져 있다
   */
  public record Applied(OrderState next, List<TimedUnits> deltas) {
    public Applied {
      deltas = List.copyOf(deltas);
    }
  }

  /** 시각(UTC 마이크로초)과 그 시각에 더할 몫. */
  public record TimedUnits(long atUs, Units units) {}

  /** 삭제가 아니고 상태가 CANCELLED가 아닌 주문만 집계에 든다. */
  public static boolean counts(String op, String status) {
    return !DELETE.equals(op) && !CANCELLED.equals(status);
  }

  /** 주문 상태를 들고 있는 기한: ordered_at이 속한 구간의 기한(ENRICH-R8, R9). */
  public static long expiresAt(long atUs, Limits limits) {
    return Windows.expiresAt(Windows.startOf(Windows.millisOf(atUs), limits.window()), limits);
  }

  /**
   * 레코드 하나를 반영한다. 반영한 레코드보다 source_lsn이 크지 않으면 버린다(빈 값).
   *
   * @param previous 앞서 반영한 값. 처음이면 null
   * @param atUs 이 레코드의 주문 시각
   */
  public static Optional<Applied> apply(OrderState previous, OrderChange change, long atUs) {
    if (previous != null && change.sourceLsn() <= previous.sourceLsn()) {
      return Optional.empty();
    }
    List<TimedUnits> deltas = new ArrayList<>();
    if (previous != null && previous.counted()) {
      deltas.add(new TimedUnits(previous.atUs(), orders(-1, -previous.amount())));
    }
    if (change.counted()) {
      add(deltas, new TimedUnits(atUs, orders(1, change.amount())));
    }
    OrderState next = new OrderState(change.sourceLsn(), atUs, change.counted(), change.amount());
    return Optional.of(new Applied(next, deltas));
  }

  /** 같은 시각의 몫은 합친다. 합이 0이면 낼 몫이 없다. */
  private static void add(List<TimedUnits> deltas, TimedUnits delta) {
    if (!deltas.isEmpty() && deltas.get(0).atUs() == delta.atUs()) {
      Units merged = CategoryActivity.merge(deltas.get(0).units(), delta.units());
      deltas.clear();
      if (!CategoryActivity.isZero(merged)) {
        deltas.add(new TimedUnits(delta.atUs(), merged));
      }
      return;
    }
    deltas.add(delta);
  }

  private static Units orders(long count, long amount) {
    return new Units(0, 0, 0, 0, 0, count, amount);
  }
}
