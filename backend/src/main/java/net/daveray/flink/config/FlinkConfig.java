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

    @Value("${flink.jobmanager.jar-path}")
    private String jarPath;

    @Value("${flink.jobmanager.redis-client-jar-path}")
    private String redisClient;   

    @Value("${flink.jobmanager.dynamodb-connector-jar-path}")
    private String dynamodbConnector;   
    
    @Value("${flink.jobmanager.utils-jar-path}")
    private String utilsJar;
    
    @Value("${flink.jobmanager.netty-jar-path}")
    private String nettyJar;   
    
    @Value("${flink.jobmanager.netty-common-jar-path}")
    private String nettyCommonJar;   
    
    @Value("${flink.jobmanager.reactive-streams-jar-path}")
    private String reactiveStreams; 
    
    @Value("${flink.jobmanager.netty-handler-jar-path}")
    private String nettyHandler; 
    
    @Value("${flink.jobmanager.netty-resolver-jar-path}")
    private String nettyResolver;     
    
    @Value("${flink.jobmanager.reactor-core-jar-path}")
    private String reactorCore;     

    @Value("${flink.jobmanager.netty-buffer-jar-path}")
    private String nettyBuffer;     

    @Value("${flink.jobmanager.netty-codec-jar-path}")
    private String nettyCodec;      

    @Value("${flink.jobmanager.dynamodb-jar-path}")
    private String dynamodbJar;      

    @Value("${flink.jobmanager.aws-core-jar-path}")
    private String awsCoreJar;      

    @Value("${flink.jobmanager.sdk-core-jar-path}")
    private String sdkCoreJar;      
    
    @Value("${flink.jobmanager.auth-jar-path}")
    private String authJar;

    @Value("${flink.jobmanager.http-client-jar-path}")
    private String httpClientJar;

    @Value("${flink.jobmanager.aws-base-jar-path}")
    private String awsBaseJar;

    @Value("${flink.jobmanager.sts-jar-path}")
    private String stsJar;
    
    @Value("${flink.jobmanager.netty-client-jar-path}")
    private String nettyClientJar;    
    
    @Value("${flink.jobmanager.regions-jar-path}")
    private String regionsJar;

    @Value("${flink.jobmanager.profiles-jar-path}")
    private String profilesJar;   
  
    @Value("${flink.jobmanager.json-utils-jar-path}")
    private String jsonUtilsJar;
    
    @Value("${flink.jobmanager.third-party-jackson-jar-path}")
    private String thirdPartyJacksonJar;
    
    @Value("${flink.jobmanager.endpoints-spi-jar-path}")
    private String endpointsSpiJar;
    
    @Value("${flink.jobmanager.metrics-spi-jar-path}")
    private String metricsSpiJar;
    
    @Value("${flink.jobmanager.aws-json-protocol-jar-path}")
    private String awsJsonProtocolJar;
    
    @Value("${flink.jobmanager.protocol-core-jar-path}")
    private String protocolCoreJar;
    
    @Value("${flink.jobmanager.netty-codec-http2-jar-path}")
    private String nettyCodecHttp2Jar;
    
    @Value("${flink.jobmanager.netty-codec-http-jar-path}")
    private String nettyCodecHttpJar;
    
    @Value("${flink.jobmanager.signalr-jar-path}")
    private String signalrJar;   

    @Value("${flink.jobmanager.slf4j-api-jar-path}")
    private String slf4jApiJar;
    
    @Value("${flink.jobmanager.google-gson-jar-path}")
    private String GoogleGsonJar;
    
    @Value("${flink.jobmanager.rxjava-jar-path}")
    private String rxjavaJar;

    @Value("${flink.jobmanager.okhttp-jar-path}")
    private String okhttpJar;

    @Value("${flink.jobmanager.kotlin-stdlib-jar-path}")
    private String kotlinStdlibJar;

    @Value("${flink.jobmanager.okio-jar-path}")
    private String okioJar;

    @Value("${flink.jobmanager.okio-jvm-jar-path}")
    private String okioJvmJar;    
    
    
    
    @Bean StreamExecutionEnvironment streamExecutionEnvironment() {
        System.out.println("FlinkConfig:: Connecting client environment to remote JobManager at " + host + ":" + port);
        System.out.println("FlinkConfig:: providing: "+jarPath);
        System.out.println("FlinkConfig:: providing: "+redisClient);
        System.out.println("FlinkConfig:: providing: "+dynamodbConnector);
        System.out.println("FlinkConfig:: providing: "+utilsJar);
        System.out.println("FlinkConfig:: providing: "+nettyJar);
        System.out.println("FlinkConfig:: providing: "+nettyCommonJar);
        System.out.println("FlinkConfig:: providing: "+reactiveStreams);
        System.out.println("FlinkConfig:: providing: "+nettyHandler);
        System.out.println("FlinkConfig:: providing: "+nettyResolver);
        System.out.println("FlinkConfig:: providing: "+reactorCore);
        System.out.println("FlinkConfig:: providing: "+nettyBuffer);
        System.out.println("FlinkConfig:: providing: "+nettyCodec);
        System.out.println("FlinkConfig:: providing: "+dynamodbJar);
        System.out.println("FlinkConfig:: providing: "+awsCoreJar);
        System.out.println("FlinkConfig:: providing: "+sdkCoreJar);
        System.out.println("FlinkConfig:: providing: "+authJar);
        System.out.println("FlinkConfig:: providing: "+httpClientJar);
        System.out.println("FlinkConfig:: providing: "+awsBaseJar);
        System.out.println("FlinkConfig:: providing: "+stsJar);
        System.out.println("FlinkConfig:: providing: "+nettyClientJar);
        System.out.println("FlinkConfig:: providing: "+regionsJar);
        System.out.println("FlinkConfig:: providing: "+profilesJar);
        System.out.println("FlinkConfig:: providing: "+jsonUtilsJar);
        System.out.println("FlinkConfig:: providing: "+thirdPartyJacksonJar);
        System.out.println("FlinkConfig:: providing: "+endpointsSpiJar);
        System.out.println("FlinkConfig:: providing: "+metricsSpiJar);
        System.out.println("FlinkConfig:: providing: "+awsJsonProtocolJar);
        System.out.println("FlinkConfig:: providing: "+protocolCoreJar);
        System.out.println("FlinkConfig:: providing: "+nettyCodecHttp2Jar);
        System.out.println("FlinkConfig:: providing: "+nettyCodecHttpJar);
        System.out.println("FlinkConfig:: providing: "+signalrJar);
        System.out.println("FlinkConfig:: providing: "+slf4jApiJar);
        System.out.println("FlinkConfig:: providing: "+GoogleGsonJar);
        System.out.println("FlinkConfig:: providing: "+rxjavaJar);
        System.out.println("FlinkConfig:: providing: "+okhttpJar);
        System.out.println("FlinkConfig:: providing: "+okioJar);
        System.out.println("FlinkConfig:: providing: "+kotlinStdlibJar);        
        
        // Construct an external cluster client execution handle and link the jar file asset
        return StreamExecutionEnvironment.createRemoteEnvironment(
            host,
            port,
            jarPath,
            redisClient,
            dynamodbConnector,
            utilsJar,
            nettyJar,
            nettyCommonJar,
            reactiveStreams,
            nettyHandler,
            nettyResolver,
            reactorCore,
            nettyBuffer,
            nettyCodec,
            dynamodbJar,
            awsCoreJar,
            sdkCoreJar,
            authJar,
            httpClientJar,
            awsBaseJar,
            stsJar,
            nettyClientJar,
            regionsJar,
            profilesJar,
            jsonUtilsJar,
            thirdPartyJacksonJar,
            endpointsSpiJar,
            metricsSpiJar,
            awsJsonProtocolJar,
            protocolCoreJar,
            nettyCodecHttp2Jar,
            nettyCodecHttpJar,
            signalrJar,
            slf4jApiJar,
            GoogleGsonJar,
            rxjavaJar,
            okhttpJar,
            okioJar,
            okioJvmJar,
            kotlinStdlibJar            
        );
        
    }
}
