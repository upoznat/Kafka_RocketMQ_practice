# ─── Stage 1: Build ───────────────────────────────────────────────────────────
# Uses JDK to compile and package the fat JAR.
# Copies pom.xml and Maven Wrapper first so the dependency layer is cached
# separately — dependencies are only re-downloaded when pom.xml changes.
FROM eclipse-temurin:17-jdk-jammy AS build

WORKDIR /app

COPY .mvn/ .mvn/
COPY mvnw pom.xml ./
RUN chmod +x mvnw && ./mvnw dependency:resolve -q --no-transfer-progress

COPY src/ src/
RUN ./mvnw package -DskipTests -q --no-transfer-progress

# ─── Stage 2: Runtime ─────────────────────────────────────────────────────────
# Uses a minimal JRE image — no compiler, no Maven, smaller attack surface.
FROM eclipse-temurin:17-jre-jammy

WORKDIR /app

COPY --from=build /app/target/betting-settlement.jar app.jar

# Application port + management/actuator port
EXPOSE 8080 28208

ENTRYPOINT ["java", "-jar", "app.jar"]
