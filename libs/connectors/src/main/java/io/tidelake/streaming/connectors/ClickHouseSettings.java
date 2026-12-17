package io.tidelake.streaming.connectors;

/**
 * ClickHouse의 접속 정보.
 *
 * @param url HTTPS 주소. 서버 인증서의 CA는 JVM의 신뢰 저장소에 있어야 한다(코드에 인증서 경로를 두지 않는다)
 */
public record ClickHouseSettings(String url, String user, String password) {}
