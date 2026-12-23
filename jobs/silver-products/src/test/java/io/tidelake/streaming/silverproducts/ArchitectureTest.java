package io.tidelake.streaming.silverproducts;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import org.junit.jupiter.api.Test;

/** 의존 방향을 지킨다: 판정·변환 로직과 값은 Flink와 Kafka, 연산자를 모른다. */
class ArchitectureTest {
  private static final JavaClasses CLASSES =
      new ClassFileImporter()
          .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
          .importPackages("io.tidelake.streaming.silverproducts");

  @Test
  void ruleAndModelDoNotKnowFlinkOrKafka() {
    noClasses()
        .that()
        .resideInAnyPackage("..rule..", "..model..")
        .should()
        .dependOnClassesThat()
        .resideInAnyPackage("org.apache.flink..", "org.apache.kafka..", "..function..")
        .check(CLASSES);
  }

  @Test
  void functionsDoNotKnowTheEntryPoint() {
    noClasses()
        .that()
        .resideInAnyPackage("..function..", "..rule..", "..model..")
        .should()
        .dependOnClassesThat()
        .haveSimpleNameStartingWith("SilverProducts")
        .check(CLASSES);
  }
}
