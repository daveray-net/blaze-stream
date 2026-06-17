package net.daveray.dynamodb;

import java.util.HashMap;
import java.util.Map;

import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.connector.base.sink.writer.ElementConverter;
import org.apache.flink.connector.dynamodb.sink.DynamoDbWriteRequest;
import org.apache.flink.connector.dynamodb.sink.DynamoDbWriteRequestType;

import software.amazon.awssdk.services.dynamodb.model.AttributeValue;

/*
 * Correct interface type: DynamoDbWriteRequest
 */
public class MarketDataDynamoDbWriteRequest implements ElementConverter<String, DynamoDbWriteRequest> {
    private static final long serialVersionUID = -6221956501866324033L;

	@Override
    public DynamoDbWriteRequest apply(String jsonElement, SinkWriter.Context context) {
        Map<String, AttributeValue> item = new HashMap<>();
        
        // ... build item map ...
        // 1. Generate a unique key identifier for your Dynamo row entry
        item.put( "id", AttributeValue.builder()
        		.s(
        			java.util.UUID.randomUUID().toString().toString()).build() 
        			);
        
        // 2. Map the raw incoming JSON block into a document attribute string
        item.put( "payload", AttributeValue.builder()
        		.s( 	
        			jsonElement.toString()).build()
        			);
        
        // 3. Capture system execution ingestion time for index filtering later
        item.put( "ingest_timestamp", AttributeValue.builder()
        		.n( 	
    				Long.valueOf( System.currentTimeMillis() ).toString()).build() 
        			);
        
        return DynamoDbWriteRequest.builder()
                .setType(DynamoDbWriteRequestType.PUT)
                .setItem(item)
                .build();
    }
}
