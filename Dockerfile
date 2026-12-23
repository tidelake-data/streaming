# 잡 이미지(잡마다 jar 하나, 이미지는 하나). 어느 잡을 돌릴지는 배포 선언의 jarURI가 정한다. CI가 main의 커밋마다 만들어 커밋 해시를 태그로 올린다.
# 빌드 전에 `./gradlew shadowJar`로 jar를 만들어 둔다.
FROM flink:2.3.1-java17

# 체크포인트를 S3 호환 스토리지에 둔다. 파일 시스템 플러그인은 배포판의 opt/에 들어 있다.
RUN mkdir -p /opt/flink/plugins/s3-fs-hadoop \
    && cp /opt/flink/opt/flink-s3-fs-hadoop-*.jar /opt/flink/plugins/s3-fs-hadoop/

COPY --chown=flink:flink jobs/bronze-behavior/build/libs/bronze-behavior.jar /opt/flink/usrlib/bronze-behavior.jar
COPY --chown=flink:flink jobs/silver-behavior/build/libs/silver-behavior.jar /opt/flink/usrlib/silver-behavior.jar
COPY --chown=flink:flink jobs/gold-behavior/build/libs/gold-behavior.jar /opt/flink/usrlib/gold-behavior.jar
COPY --chown=flink:flink jobs/silver-products/build/libs/silver-products.jar /opt/flink/usrlib/silver-products.jar
