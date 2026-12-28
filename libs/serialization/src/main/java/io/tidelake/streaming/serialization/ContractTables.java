package io.tidelake.streaming.serialization;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.avro.Schema;

/** 빌드 때 고정한 contracts 커밋에서 받아 실은 테이블 정의(tables.toml). 테이블의 키를 손으로 다시 적지 않는다. */
public final class ContractTables {
  private static final String RESOURCE = "/contracts/tables.toml";
  // TOML 전체가 아니라 tables.toml이 쓰는 모양만 읽는다. 모르는 줄은 넘기지 않고 실패한다.
  private static final Pattern HEADER = Pattern.compile("^\\[tables\\.\"([^\"]+)\"]$");
  private static final Pattern TEXT = Pattern.compile("^(schema|version|description) = \"(.*)\"$");
  private static final Pattern KEY = Pattern.compile("^key = \\[(.*)]$");
  private static final Pattern KEY_ITEM = Pattern.compile("\"([^\"]+)\"");

  /** 계약에 version이 없을 때 ClickHouse 사본이 키마다 남길 행을 가리는 컬럼(메인 레포 ADR-0009). */
  public static final String DEFAULT_VERSION = "event_count";

  private ContractTables() {}

  /**
   * 계약의 테이블 하나.
   *
   * @param name 데이터베이스(네임스페이스)와 테이블 이름을 점으로 이은 것
   * @param schema 한 행의 형식. 필드 순서가 컬럼 순서다
   * @param key 한 행을 가리키는 필드들. 테이블은 키마다 최신 값 하나를 가진다
   * @param version ClickHouse 사본이 키마다 이 값이 가장 큰 행을 남기는 컬럼(ENRICHOPS-R1)
   */
  public record Table(String name, Schema schema, List<String> key, String version) {
    public Table {
      key = List.copyOf(key);
    }

    /** 버전 컬럼을 적지 않은 테이블. */
    public Table(String name, Schema schema, List<String> key) {
      this(name, schema, key, DEFAULT_VERSION);
    }

    public String namespace() {
      return name.substring(0, name.indexOf('.'));
    }

    public String shortName() {
      return name.substring(name.indexOf('.') + 1);
    }
  }

  /** tables.toml의 한 테이블에서 읽은 값. */
  record Entry(String schemaPath, List<String> key, String version) {}

  public static Table table(String name) {
    Entry entry = parse(readLines()).get(name);
    if (entry == null) {
      throw new IllegalArgumentException("table not in contract: " + name);
    }
    return new Table(
        name,
        ContractSchemas.load("/contracts/" + entry.schemaPath()),
        entry.key(),
        entry.version());
  }

  static Map<String, Entry> parse(List<String> lines) {
    Map<String, Entry> tables = new LinkedHashMap<>();
    String name = null;
    String schemaPath = null;
    List<String> key = List.of();
    String version = DEFAULT_VERSION;
    for (String raw : lines) {
      String line = raw.strip();
      if (line.isEmpty() || line.startsWith("#")) {
        continue;
      }
      Matcher header = HEADER.matcher(line);
      if (header.matches()) {
        if (name != null) {
          tables.put(name, entry(name, schemaPath, key, version));
        }
        name = header.group(1);
        schemaPath = null;
        key = List.of();
        version = DEFAULT_VERSION;
        continue;
      }
      Matcher text = TEXT.matcher(line);
      Matcher keys = KEY.matcher(line);
      if (name == null || !(text.matches() || keys.matches())) {
        throw new IllegalStateException("unsupported line in tables.toml: " + line);
      }
      if (keys.matches()) {
        key = items(keys.group(1));
      } else if (text.group(1).equals("schema")) {
        schemaPath = text.group(2);
      } else if (text.group(1).equals("version")) {
        version = text.group(2);
      }
    }
    if (name != null) {
      tables.put(name, entry(name, schemaPath, key, version));
    }
    return tables;
  }

  private static Entry entry(String name, String schemaPath, List<String> key, String version) {
    if (schemaPath == null || key.isEmpty()) {
      throw new IllegalStateException("table without schema or key in tables.toml: " + name);
    }
    return new Entry(schemaPath, key, version);
  }

  private static List<String> items(String list) {
    List<String> items = new ArrayList<>();
    Matcher item = KEY_ITEM.matcher(list);
    while (item.find()) {
      items.add(item.group(1));
    }
    return items;
  }

  private static List<String> readLines() {
    try (InputStream in = ContractTables.class.getResourceAsStream(RESOURCE)) {
      if (in == null) {
        throw new IllegalStateException("contract tables not found on classpath: " + RESOURCE);
      }
      return new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8)).lines().toList();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
