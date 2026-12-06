FROM eclipse-temurin:17-jre
WORKDIR /app
COPY target/facebook-pulse-1.0.0.jar /app/facebook-pulse.jar
RUN mkdir /state && chown 1000:1000 /state /app
USER 1000:1000
ENTRYPOINT ["java", "-jar", "/app/facebook-pulse.jar"]
