package io.tidelake.streaming.goldbehavior.rule;

import io.tidelake.streaming.goldbehavior.model.Limits;
import io.tidelake.streaming.goldbehavior.model.ProductVersion;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/** 상품의 판 고르기·넣기·줄이기(ENRICH-R2, R3). 판정은 source_lsn과 updated_at만 쓰고 도착 순서에 기대지 않는다. */
public final class ProductVersions {
  private static final String DELETE = "d";
  private static final long MICROS_PER_MILLI = 1_000;

  private ProductVersions() {}

  /** 그 변경이 판을 만드는지. 삭제(d)는 판을 만들지도 지우지도 않는다(ENRICH-R3). */
  public static boolean isVersion(String op) {
    return !DELETE.equals(op);
  }

  /**
   * 시각 atUs의 판: 시작 시각이 atUs 이하인 판 가운데 source_lsn이 가장 큰 것(ENRICH-R2).
   *
   * <p>시작 시각이 아니라 lsn으로 가리는 이유: 한 행을 고치는 두 트랜잭션이 잠금을 기다리면 updated_at의 순서와 커밋 순서가 뒤바뀔 수 있다(메인 레포 설계
   * 014).
   */
  public static Optional<ProductVersion> at(List<ProductVersion> versions, long atUs) {
    ProductVersion chosen = null;
    for (ProductVersion version : versions) {
      if (version.startUs() <= atUs
          && (chosen == null || version.sourceLsn() > chosen.sourceLsn())) {
        chosen = version;
      }
    }
    return Optional.ofNullable(chosen);
  }

  public static boolean contains(List<ProductVersion> versions, long sourceLsn) {
    return versions.stream().anyMatch(version -> version.sourceLsn() == sourceLsn);
  }

  /** 판을 더한 새 목록. 같은 source_lsn의 판은 한 번만 넣는다(다시 읽은 같은 레코드). */
  public static List<ProductVersion> add(List<ProductVersion> versions, ProductVersion version) {
    List<ProductVersion> added = new ArrayList<>(versions);
    if (!contains(versions, version.sourceLsn())) {
      added.add(version);
    }
    return List.copyOf(added);
  }

  /**
   * 시작 시각이 beforeUs보다 앞선 판은 그 가운데 source_lsn이 가장 큰 하나만 남긴 새 목록.
   *
   * <p>beforeUs 이후 시각의 판은 앞선 판 전체에서 lsn이 가장 큰 것만 후보가 되므로 고르는 결과가 같다.
   */
  public static List<ProductVersion> trim(List<ProductVersion> versions, long beforeUs) {
    List<ProductVersion> old =
        versions.stream().filter(version -> version.startUs() < beforeUs).toList();
    List<ProductVersion> kept = new ArrayList<>();
    at(old, beforeUs).ifPresent(kept::add);
    versions.stream().filter(version -> version.startUs() >= beforeUs).forEach(kept::add);
    return List.copyOf(kept);
  }

  /**
   * 워터마크가 이 시각에 닿으면 이보다 앞선 시각의 판을 고를 입력이 더 오지 않는다.
   *
   * <p>설계는 워터마크 − 허용 기간 − 순서 어긋남 허용이다. 구간의 길이를 더 뺀다: 기한이 남은 구간의 첫머리 시각에 온 주문(ENRICH-R8)도 그 시각의 판을
   * 고를 수 있어야 하기 때문이다.
   */
  public static long trimBeforeUs(long watermarkMs, Limits limits) {
    return (watermarkMs - keep(limits)) * MICROS_PER_MILLI;
  }

  /** 그 판이 {@link #trimBeforeUs}에 걸려 줄여질 수 있게 되는 워터마크. */
  public static long oldAtMs(ProductVersion version, Limits limits) {
    return Windows.millisOf(version.startUs()) + keep(limits);
  }

  /** 워터마크가 판의 시작 + 보정 기간 + 순서 어긋남 허용을 지났으면 늦은 판이다(ENRICH-R7). */
  public static boolean isLate(
      ProductVersion version, long watermarkMs, Limits limits, Duration correction) {
    return watermarkMs
        >= Windows.millisOf(version.startUs())
            + correction.toMillis()
            + limits.outOfOrderness().toMillis();
  }

  private static long keep(Limits limits) {
    return limits.window().toMillis()
        + limits.lateness().toMillis()
        + limits.outOfOrderness().toMillis();
  }
}
