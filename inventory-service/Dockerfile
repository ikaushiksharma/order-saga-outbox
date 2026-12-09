# Built from the REPOSITORY ROOT so the multi-module reactor is available:
#   docker build -f inventory-service/Dockerfile -t inventory-service .
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /build
COPY pom.xml .
COPY common/pom.xml common/
COPY order-service/pom.xml order-service/
COPY payment-service/pom.xml payment-service/
COPY inventory-service/pom.xml inventory-service/
COPY e2e-tests/pom.xml e2e-tests/
# Resolve dependencies before copying sources so Docker caches this layer across code changes.
RUN mvn -B -pl common,inventory-service -am dependency:go-offline -DskipTests || true

COPY common/src common/src
COPY inventory-service/src inventory-service/src
RUN mvn -B -pl common,inventory-service -am clean package -DskipTests

FROM eclipse-temurin:21-jre-alpine AS runtime
WORKDIR /app
RUN addgroup -S app && adduser -S -G app app
# The 'exec' classifier is the runnable fat jar; the unclassified jar is the plain library jar.
COPY --from=build /build/inventory-service/target/*-exec.jar app.jar
RUN chown -R app:app /app
USER app
EXPOSE 8083
ENV JAVA_OPTS="-XX:MaxRAMPercentage=75.0 -XX:+UseG1GC"
HEALTHCHECK --interval=15s --timeout=3s --start-period=60s --retries=5 \
  CMD wget -qO- http://localhost:8083/actuator/health | grep -q '"status":"UP"' || exit 1
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar app.jar"]
