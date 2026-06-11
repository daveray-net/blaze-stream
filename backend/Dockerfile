# Build stage
FROM eclipse-temurin:17-jdk-alpine AS builder
WORKDIR /app

# 1. Install Maven directly into the Alpine container
RUN apk add --no-cache maven
#RUN mvn dependency:go-offline

# 2. Copy ONLY the files you actually have on your laptop
COPY pom.xml ./
COPY src ./src

# 3. Build using standard 'mvn' (NO wrapper script needed!)
RUN mvn clean package -DskipTests

WORKDIR /app/target/classes
RUN jar -cvf /app/target/blaze-stream.jar net/

WORKDIR /app/target
#RUN jar -xvf blaze-stream-backend-1.0.0-SNAPSHOT.jar "BOOT-INF/lib/flink-shaded-jackson*"
#RUN unzip -j blaze-stream-backend-1.0.0-SNAPSHOT.jar "BOOT-INF/lib/flink-shaded-jackson*" -d .
RUN unzip -j $(ls *SNAPSHOT.jar) "BOOT-INF/lib/flink-shaded-jackson*" -d .
#RUN unzip -j $(ls *SNAPSHOT.jar) "BOOT-INF/lib/jackson-databind*" -d .


# Runtime stage
FROM eclipse-temurin:17-jre-alpine
WORKDIR /app
COPY --from=builder /app/target/blaze-stream-backend*.jar app.jar
COPY --from=builder /app/target /app/target

EXPOSE 8080
ENTRYPOINT ["java", "-jar", "app.jar"]



