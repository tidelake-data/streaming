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

/**
 * 빌드 때 고정한 contracts 커밋에서 받아 실은 원천 테이블 정의(sources.toml)와 그 토픽의 스키마(topics.toml). 원천 테이블의 토픽, 기본 키,
 * 컬럼 타입을 손으로 다시 적지 않는다(CDC-R3).
 */
public final class ContractSources {
  private static final String SOURCES = "/contracts/sources.toml";
  private static final String TOPICS = "/contracts/topics.toml";
  // TOML 전체가 아니라 두 파일이 쓰는 모양만 읽는다. 모르는 줄은 넘기지 않고 실패한다.
  private static final Pattern SOURCE_HEADER = Pattern.compile("^\\[sources\\.\"([^\"]+)\"]$");
  private static final Pattern TOPIC_HEADER = Pattern.compile("^\\[topics\\.\"([^\"]+)\"]$");
  private static final Pattern TEXT = Pattern.compile("^(\\w+) = \"(.*)\"$");
  private static final Pattern PRIMARY_KEY = Pattern.compile("^primary_key = \\[(.*)]$");
  private static final Pattern ITEM = Pattern.compile("\"([^\"]+)\"");
  private static final Pattern COLUMN =
      Pattern.compile(
          "^\\{ name = \"([^\"]+)\", type = \"([^\"]+)\", nullable = (true|false) },?$");
  private static final String COLUMNS_OPEN = "columns = [";
  private static final String COLUMNS_CLOSE = "]";

  private ContractSources() {}

  /**
   * 원천 테이블의 컬럼 하나.
   *
   * @param type PostgreSQL의 타입 이름(text, bigint, timestamptz)
   */
  public record Column(String name, String type, boolean nullable) {}

  /**
   * 계약의 원천 테이블 하나.
   *
   * @param name DB, 스키마, 테이블 이름을 점으로 이은 것
   * @param topic 이 테이블의 변경을 싣는 토픽
   * @param primaryKey 기본 키 컬럼들. 토픽의 메시지 키와 같다
   * @param columns 테이블의 컬럼. 순서가 변경 레코드의 앞쪽 필드 순서다
   * @param schema 변경 레코드의 형식
   */
  public record Source(
      String name, String topic, List<String> primaryKey, List<Column> columns, Schema schema) {
    public Source {
      primaryKey = List.copyOf(primaryKey);
      columns = List.copyOf(columns);
    }

    /** 테이블 이름만(마지막 점 뒤). */
    public String table() {
      return name.substring(name.lastIndexOf('.') + 1);
    }
  }

  /** sources.toml의 한 원천에서 읽은 값. */
  record Entry(String topic, List<String> primaryKey, List<Column> columns) {}

  public static Source source(String name) {
    Entry entry = parseSources(readLines(SOURCES)).get(name);
    if (entry == null) {
      throw new IllegalArgumentException("source not in contract: " + name);
    }
    String schemaPath = parseTopicSchemas(readLines(TOPICS)).get(entry.topic());
    if (schemaPath == null) {
      throw new IllegalStateException("topic of source " + name + " not in contract");
    }
    return new Source(
        name,
        entry.topic(),
        entry.primaryKey(),
        entry.columns(),
        ContractSchemas.load("/contracts/" + schemaPath));
  }

  static Map<String, Entry> parseSources(List<String> lines) {
    Map<String, Entry> sources = new LinkedHashMap<>();
    String name = null;
    String topic = null;
    List<String> primaryKey = List.of();
    List<Column> columns = new ArrayList<>();
    boolean inColumns = false;
    for (String raw : lines) {
      String line = raw.strip();
      if (line.isEmpty() || line.startsWith("#")) {
        continue;
      }
      if (inColumns) {
        if (line.equals(COLUMNS_CLOSE)) {
          inColumns = false;
        } else {
          columns.add(column(line));
        }
        continue;
      }
      Matcher header = SOURCE_HEADER.matcher(line);
      if (header.matches()) {
        if (name != null) {
          sources.put(name, entry(name, topic, primaryKey, columns));
        }
        name = header.group(1);
        topic = null;
        primaryKey = List.of();
        columns = new ArrayList<>();
        continue;
      }
      Matcher key = PRIMARY_KEY.matcher(line);
      Matcher text = TEXT.matcher(line);
      if (name == null) {
        throw unsupported(SOURCES, line);
      }
      if (line.equals(COLUMNS_OPEN)) {
        inColumns = true;
      } else if (key.matches()) {
        primaryKey = items(key.group(1));
      } else if (!text.matches()) {
        throw unsupported(SOURCES, line);
      } else if (text.group(1).equals("topic")) {
        topic = text.group(2);
      }
    }
    if (name != null) {
      sources.put(name, entry(name, topic, primaryKey, columns));
    }
    return sources;
  }

  /** 토픽 이름에서 스키마 파일의 경로로. */
  static Map<String, String> parseTopicSchemas(List<String> lines) {
    Map<String, String> schemas = new LinkedHashMap<>();
    String topic = null;
    for (String raw : lines) {
      String line = raw.strip();
      if (line.isEmpty() || line.startsWith("#")) {
        continue;
      }
      Matcher header = TOPIC_HEADER.matcher(line);
      if (header.matches()) {
        topic = header.group(1);
        continue;
      }
      Matcher text = TEXT.matcher(line);
      if (topic == null || !text.matches()) {
        throw unsupported(TOPICS, line);
      }
      if (text.group(1).equals("schema")) {
        schemas.put(topic, text.group(2));
      }
    }
    return schemas;
  }

  private static Column column(String line) {
    Matcher column = COLUMN.matcher(line);
    if (!column.matches()) {
      throw unsupported(SOURCES, line);
    }
    return new Column(column.group(1), column.group(2), Boolean.parseBoolean(column.group(3)));
  }

  private static Entry entry(
      String name, String topic, List<String> primaryKey, List<Column> columns) {
    if (topic == null || primaryKey.isEmpty() || columns.isEmpty()) {
      throw new IllegalStateException(
          "source without topic, primary key or columns in sources.toml: " + name);
    }
    return new Entry(topic, primaryKey, List.copyOf(columns));
  }

  private static IllegalStateException unsupported(String resource, String line) {
    return new IllegalStateException("unsupported line in " + resource + ": " + line);
  }

  private static List<String> items(String list) {
    List<String> items = new ArrayList<>();
    Matcher item = ITEM.matcher(list);
    while (item.find()) {
      items.add(item.group(1));
    }
    return items;
  }

  private static List<String> readLines(String resource) {
    try (InputStream in = ContractSources.class.getResourceAsStream(resource)) {
      if (in == null) {
        throw new IllegalStateException("contract file not found on classpath: " + resource);
      }
      return new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8)).lines().toList();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
