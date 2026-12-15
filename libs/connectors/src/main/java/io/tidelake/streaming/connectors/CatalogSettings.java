package io.tidelake.streaming.connectors;

import java.util.HashMap;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.flink.CatalogLoader;

/** Iceberg REST 카탈로그와 그 테이블이 놓인 S3 호환 스토리지의 접속 정보. */
public record CatalogSettings(Rest rest, ObjectStorage storage) {
  /** 카탈로그 주소와 OAuth2 클라이언트 자격 증명. */
  public record Rest(String uri, String warehouse, String clientId, String clientSecret) {}

  public record ObjectStorage(String endpoint, String accessKey, String secretKey, String region) {}

  public Map<String, String> properties() {
    Map<String, String> properties = new HashMap<>();
    properties.put("uri", rest.uri());
    properties.put("warehouse", rest.warehouse());
    properties.put("credential", rest.clientId() + ":" + rest.clientSecret());
    properties.put("oauth2-server-uri", rest.uri() + "/v1/oauth/tokens");
    properties.put("scope", "PRINCIPAL_ROLE:ALL");
    properties.put("io-impl", "org.apache.iceberg.aws.s3.S3FileIO");
    properties.put("s3.endpoint", storage.endpoint());
    // S3 호환 스토리지는 버킷 이름을 호스트가 아니라 경로에 둔다.
    properties.put("s3.path-style-access", "true");
    properties.put("s3.access-key-id", storage.accessKey());
    properties.put("s3.secret-access-key", storage.secretKey());
    properties.put("client.region", storage.region());
    return Map.copyOf(properties);
  }

  public CatalogLoader loader() {
    return CatalogLoader.rest("lakehouse", new Configuration(), properties());
  }
}
