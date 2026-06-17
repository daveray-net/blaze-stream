package net.daveray.flink.executor;

import java.util.Properties;

import org.apache.flink.connector.dynamodb.sink.DynamoDbSinkBuilder;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.PrintSinkFunction;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import net.daveray.dynamodb.MarketDataDynamoDbJsonConverter;
import net.daveray.flink.pipeline.Orchestrator;
import net.daveray.flink.provider.FlinkSourceProvider;
import net.daveray.flink.provider.FlinkSourceProviderFactory;
import net.daveray.redis.LettucePubSubSink;

/**
 * Standard service framework tasked with starting structural execution engines
 * using supplied dynamic orchestrators.
 */
@Component
public class FlinkJobRunner {

    @Autowired
    private StreamExecutionEnvironment streamExecutionEnvironment;

    @Autowired
    private FlinkExecutor flinkExecutor;

    @Autowired
    FlinkSourceProviderFactory providerFactory;
    
    @Autowired
    Properties dynamoDbProperties;

    @Autowired
    Properties redisProperties;
    
    
    @SuppressWarnings("unchecked")
	public void supply(Orchestrator orchestrator) {
    	try {
    		System.out.println("FlinkJobRunner:: Launching pipelines using orchestrator parameters...");
    		// Load custom dynamic environment context sources cleanly
    		FlinkSourceProvider sourceProvider = providerFactory.getProvider();
    		DataStream<String> inputStream = streamExecutionEnvironment.addSource(sourceProvider.getSource()); 
			//@TODO .fromSource( sourceProvider.getSource(), WatermarkStrategy.noWatermarks(), "Market-Data-Source");

    		// Sequence data records across the transformer orchestrator chain
    		DataStream<String> processedStream = (DataStream<String>) ( orchestrator.process(inputStream) );
    		
    		//SINK STD OUT...d
    		processedStream.addSink(new PrintSinkFunction<>());
    		
    		// SINK 1: Send live to Redis Pub/Sub for immediate Spring -> React streaming
			//"redis-broker", redisPort, "market-data"
    		System.out.println("redisProperties: "+redisProperties.toString());
    		
    		processedStream.addSink(new LettucePubSubSink(
    				redisProperties.getProperty("url"),
    				redisProperties.getProperty("channel")
    			));

    		// SINK 2: Send to DynamoDB Local for permanent storage
    		// Force the AWS client inside Flink to use the Docker container address
    		System.out.println("dynamoDbProperties"+dynamoDbProperties.toString());
            processedStream.sinkTo(new DynamoDbSinkBuilder<String>()
            		.setDynamoDbProperties(dynamoDbProperties)
                    .setElementConverter(
                    		new MarketDataDynamoDbJsonConverter()
                    		)
                    .setTableName("Market_History")
                    .build()
                );    		    		
            // SINK 2: Persist data to Local DynamoDB 
    		//processedStream.sinkTo(new DynamoDbSink()); 

    		flinkExecutor.execute(streamExecutionEnvironment, "Market-Ingest-Pipeline-Refactored");

    	} catch (Exception e) {
    		System.err.println("Pipeline engine failed during execution layout: " + e.getMessage());
    	}
    }



}
