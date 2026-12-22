FROM eclipse-temurin:21-jre-alpine
COPY target/pond-example-0.2.0-all.jar /app.jar
USER nobody
ENTRYPOINT ["java", "-jar", "/app.jar"]
