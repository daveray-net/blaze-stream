package net.daveray.flink.config;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Spring configuration class initializing a cluster-aware RemoteStreamEnvironment
 * to execute pipelines on a separate distributed Flink container node.
 */
@Configuration
public class FlinkConfig {

    @Value("${flink.jobmanager.host:flink-jobmanager}")
    private String host;

    @Value("${flink.jobmanager.port:8081}")
    private int port;

    @Value("${flink.jobmanager.jar-path:/app/target/blaze-stream.jar}")
    private String jarPath;

    @Bean
    public StreamExecutionEnvironment streamExecutionEnvironment() {
        System.out.println("FlinkConfig:: Connecting client environment to remote JobManager at " + host + ":" + port);

        // Construct an external cluster client execution handle and link the jar file asset
        return StreamExecutionEnvironment.createRemoteEnvironment(
            host,
            port,
            jarPath
        );
    }
}
