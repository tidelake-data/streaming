package io.tidelake.streaming.connectors;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class CatalogSettingsTest {
  private static final CatalogSettings SETTINGS =
      new CatalogSettings(
          new CatalogSettings.Rest(
              "https://polaris:8181/api/catalog", "lakehouse", "client", "catalog-secret"),
          new CatalogSettings.ObjectStorage(
              "https://s3:8333", "access", "s3-secret", "ap-northeast-2"));

  @Test
  void usesRestCatalogWithOwnS3Keys() {
    assertThat(SETTINGS.properties())
        .containsEntry("uri", "https://polaris:8181/api/catalog")
        .containsEntry("warehouse", "lakehouse")
        .containsEntry("credential", "client:catalog-secret")
        .containsEntry("oauth2-server-uri", "https://polaris:8181/api/catalog/v1/oauth/tokens")
        .containsEntry("io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .containsEntry("s3.endpoint", "https://s3:8333")
        .containsEntry("s3.path-style-access", "true")
        .containsEntry("s3.access-key-id", "access")
        .containsEntry("s3.secret-access-key", "s3-secret")
        .containsEntry("client.region", "ap-northeast-2");
  }

  @Test
  void loaderIsBuiltWithoutConnecting() {
    assertThat(SETTINGS.loader()).isNotNull();
  }
}
