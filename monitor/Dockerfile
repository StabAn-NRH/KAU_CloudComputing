# 1단계: Maven으로 jar 빌드 (VM에 Java를 설치할 필요가 없다)
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /build
COPY pom.xml .
RUN mvn -q -B dependency:go-offline
COPY src src
RUN mvn -q -B package && java -Djarmode=tools -jar target/app.jar extract --destination /out

# 2단계: 실행에 필요한 JRE와 jar만 담는다
# jar 안의 라이브러리를 lib/로 풀어서 실행한다. RocksDB의 C++ 스레드가 이벤트 리스너를 부를 때
# Spring Boot의 "jar 안의 jar"에 있는 클래스는 찾지 못하기 때문이다.
FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /out .
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "app.jar"]
