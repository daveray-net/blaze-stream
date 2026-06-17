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

RUN jar_file=$(ls *SNAPSHOT.jar) && unzip -j "$jar_file" \
        "BOOT-INF/lib/flink-shaded-jackson*" \ 
        "BOOT-INF/lib/lettuce-core*" \ 
        "BOOT-INF/lib/flink-connector-dynamodb*" \ 
        "BOOT-INF/lib/utils-*" \ 
        "BOOT-INF/lib/netty-transport-4*" \ 
        "BOOT-INF/lib/flink-shaded-netty*" \ 
        "BOOT-INF/lib/netty-common*" \ 
        "BOOT-INF/lib/reactive-streams*" \ 
        "BOOT-INF/lib/netty-handler-4*" \ 
        "BOOT-INF/lib/netty-resolver-4.*" \ 
        "BOOT-INF/lib/reactor-core*" \ 
        "BOOT-INF/lib/netty-buffer*" \ 
        "BOOT-INF/lib/netty-codec-4*" \ 
        "BOOT-INF/lib/dynamodb*" \ 
        "BOOT-INF/lib/aws-core-*" \ 
        "BOOT-INF/lib/sdk-core-*" \
        "BOOT-INF/lib/auth-*" \ 
        "BOOT-INF/lib/http-client-spi-*" \ 
        "BOOT-INF/lib/flink-connector-aws-base-*" \ 
        "BOOT-INF/lib/sts-*" \
        "BOOT-INF/lib/netty-nio-client-*" \ 
        "BOOT-INF/lib/regions-*" \ 
        "BOOT-INF/lib/profiles-*" \ 
        "BOOT-INF/lib/json-utils-*" \ 
        "BOOT-INF/lib/third-party-jackson-core-*" \
        "BOOT-INF/lib/endpoints-spi-*" \
        "BOOT-INF/lib/metrics-spi-*" \
        "BOOT-INF/lib/aws-json-protocol-*" \ 
        "BOOT-INF/lib/protocol-core-*" \
        "BOOT-INF/lib/netty-codec-http*" \ 
        -d .
        
        
# Runtime stage
FROM eclipse-temurin:17-jre-alpine
WORKDIR /app
COPY --from=builder /app/target/blaze-stream-backend*.jar app.jar
COPY --from=builder /app/target /app/target

EXPOSE 8080
ENTRYPOINT ["java", "-jar", "app.jar"]



