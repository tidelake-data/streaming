package io.tidelake.streaming.goldbehavior.rule;

import static io.tidelake.streaming.goldbehavior.Enrichments.CORRECTION;
import static io.tidelake.streaming.goldbehavior.Enrichments.LIMITS;
import static io.tidelake.streaming.goldbehavior.Enrichments.at;
import static io.tidelake.streaming.goldbehavior.Enrichments.version;
import static org.assertj.core.api.Assertions.assertThat;

import io.tidelake.streaming.goldbehavior.model.ProductVersion;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class ProductVersionsTest {
  private static final ProductVersion AT_10_00 = version(5, at(10, 0), "A", 1000);
  private static final ProductVersion AT_10_05 = version(9, at(10, 5), "B", 2000);
  private static final List<ProductVersion> TWO = List.of(AT_10_05, AT_10_00);

  @Test
  @DisplayName("[ENRICH-R2] 시각 T의 판은 시작이 T 이하인 판 가운데 lsn이 가장 큰 것이고, 없으면 비어 있다")
  void picksTheVersionWithTheLargestLsnStartedByThatTime() {
    assertThat(ProductVersions.at(TWO, at(10, 4))).contains(AT_10_00);
    assertThat(ProductVersions.at(TWO, at(10, 5))).contains(AT_10_05);
    assertThat(ProductVersions.at(TWO, at(9, 59))).isEmpty();
    assertThat(ProductVersions.at(List.of(), at(10, 0))).isEmpty();
  }

  @Test
  @DisplayName("[ENRICH-R2] 시작 시각이 같으면 lsn이 큰 판이고, 시작이 늦어도 lsn이 작으면 이기지 못한다")
  void comparesLsnNotStartTime() {
    ProductVersion sameStart = version(7, at(10, 0), "C", 3000);
    // 잠금을 기다린 트랜잭션: 시작(updated_at)은 늦지만 먼저 커밋됐다.
    ProductVersion laterStartSmallerLsn = version(3, at(10, 2), "D", 4000);

    assertThat(ProductVersions.at(List.of(AT_10_00, sameStart), at(10, 0))).contains(sameStart);
    assertThat(ProductVersions.at(List.of(AT_10_00, laterStartSmallerLsn), at(10, 3)))
        .contains(AT_10_00);
  }

  @Test
  @DisplayName("[ENRICH-R3] 삭제 레코드는 판을 만들지 않고, 삽입·수정·초기 스냅숏은 판을 만든다")
  void deletesDoNotMakeVersions() {
    assertThat(ProductVersions.isVersion("d")).isFalse();
    assertThat(ProductVersions.isVersion("c")).isTrue();
    assertThat(ProductVersions.isVersion("u")).isTrue();
    assertThat(ProductVersions.isVersion("r")).isTrue();
  }

  @Test
  @DisplayName("[ENRICH-R6] 같은 lsn의 판은 한 번만 넣고, 넣어도 원래 목록은 바뀌지 않는다")
  void addsAVersionOnce() {
    List<ProductVersion> one = List.of(AT_10_00);

    List<ProductVersion> added = ProductVersions.add(one, AT_10_05);

    assertThat(added).containsExactlyInAnyOrder(AT_10_00, AT_10_05);
    assertThat(one).containsExactly(AT_10_00);
    assertThat(ProductVersions.add(added, version(9, at(10, 5), "B", 2000))).hasSize(2);
    assertThat(ProductVersions.contains(added, 9)).isTrue();
    assertThat(ProductVersions.contains(added, 8)).isFalse();
  }

  @Test
  @DisplayName("[ENRICH-R9] 기준보다 앞선 판은 lsn이 가장 큰 하나만 남기고, 그 뒤 시각의 선택은 그대로다")
  void trimsOldVersionsWithoutChangingLaterPicks() {
    ProductVersion older = version(2, at(9, 0), "Z", 10);
    List<ProductVersion> all = List.of(older, AT_10_00, AT_10_05);

    List<ProductVersion> trimmed = ProductVersions.trim(all, at(10, 3));

    assertThat(trimmed).containsExactlyInAnyOrder(AT_10_00, AT_10_05);
    assertThat(ProductVersions.at(trimmed, at(10, 3)))
        .isEqualTo(ProductVersions.at(all, at(10, 3)));
    assertThat(ProductVersions.at(trimmed, at(10, 6)))
        .isEqualTo(ProductVersions.at(all, at(10, 6)));
  }

  @Test
  @DisplayName("[ENRICH-R9] 판을 줄이는 기준은 워터마크에서 구간, 허용 기간, 순서 어긋남 허용을 뺀 시각이다")
  void trimBoundaryLeavesRoomForTheOldestOpenWindow() {
    long watermarkMs = at(12, 0) / 1_000;

    assertThat(ProductVersions.trimBeforeUs(watermarkMs, LIMITS)).isEqualTo(at(10, 58));
    assertThat(ProductVersions.oldAtMs(AT_10_00, LIMITS)).isEqualTo(at(11, 2) / 1_000);
  }

  @Test
  @DisplayName("[ENRICH-R7] 워터마크가 판의 시작 + 보정 10분 + 순서 어긋남 1분에 닿으면 늦은 판이다")
  void aVersionIsLateAfterCorrectionAndOutOfOrderness() {
    assertThat(ProductVersions.isLate(AT_10_00, at(10, 11) / 1_000 - 1, LIMITS, CORRECTION))
        .isFalse();
    assertThat(ProductVersions.isLate(AT_10_00, at(10, 11) / 1_000, LIMITS, CORRECTION)).isTrue();
    assertThat(ProductVersions.isLate(AT_10_00, Long.MIN_VALUE, LIMITS, CORRECTION)).isFalse();
  }
}
