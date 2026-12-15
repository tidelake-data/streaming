package io.tidelake.streaming.serialization;

import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.avro.AvroSchemaProvider;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.avro.Schema;

/**
 * 스키마 레지스트리에 붙는 {@link SchemaSource}. 조회만 하고 등록하지 않는다(INGEST-R7).
 *
 * <p>판정 로직은 두지 않는다. 실제 클러스터에서 메인 레포의 e2e가 검증한다.
 */
public final class RegistrySchemas implements SchemaSource {
  private static final int CACHE_SIZE = 100;
  private static final int NOT_FOUND = 404;

  private final SchemaRegistryClient client;

  private RegistrySchemas(SchemaRegistryClient client) {
    this.client = client;
  }

  /** 작업 노드에서 클라이언트를 만드는 팩토리. 접속 정보만 직렬화돼 간다. */
  public static SchemaSourceFactory factory(String url, String user, String password) {
    HashMap<String, String> config = new HashMap<>();
    config.put("basic.auth.credentials.source", "USER_INFO");
    config.put("basic.auth.user.info", user + ":" + password);
    return () ->
        new RegistrySchemas(
            new CachedSchemaRegistryClient(
                url, CACHE_SIZE, List.of(new AvroSchemaProvider()), Map.copyOf(config)));
  }

  @Override
  public Optional<Schema> byId(int id) throws IOException {
    try {
      return Optional.of(((AvroSchema) client.getSchemaById(id)).rawSchema());
    } catch (RestClientException e) {
      if (e.getStatus() == NOT_FOUND) {
        return Optional.empty();
      }
      throw new IOException("schema registry lookup failed for id " + id, e);
    }
  }

  @Override
  public int idOf(String subject, Schema schema) throws IOException {
    try {
      // 등록이 아니라 조회다. 등록돼 있지 않으면 레지스트리가 404를 준다.
      return client.getId(subject, new AvroSchema(schema));
    } catch (RestClientException e) {
      throw new IOException("schema is not registered under subject " + subject, e);
    }
  }
}
