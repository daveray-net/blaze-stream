package net.daveray.dynamodb;

import org.apache.flink.connector.base.sink.writer.ElementConverter;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.WriteRequest;
import software.amazon.awssdk.services.dynamodb.model.PutRequest;
import java.util.HashMap;
import java.util.Map;
import org.apache.flink.api.connector.sink2.SinkWriter;

@SuppressWarnings("hiding")
public class MarketDataDynamoDbElementConverter<String,DynamoDbWriteRequest> implements ElementConverter<String, WriteRequest> {
//	The method setElementConverter(ElementConverter<String,DynamoDbWriteRequest>) in the type DynamoDbSinkBuilder<String> is not applicable for the arguments (ElementConverter<String,WriteRequest>)	FlinkJobRunner.java	/blaze-stream-backend/src/main/java/net/daveray/flink/executor	line 67	Java Problem

    private static final long serialVersionUID = 1L;

    @SuppressWarnings("unchecked")
	@Override
    public WriteRequest apply(String jsonElement, SinkWriter.Context context) {
        Map<String, AttributeValue> item = new HashMap<String, AttributeValue>();
        
        // 1. Generate a unique key identifier for your Dynamo row entry
        item.put((String) "id", AttributeValue.builder()
        		.s(
        			java.util.UUID.randomUUID().toString().toString()).build() 
        			);
        
        // 2. Map the raw incoming JSON block into a document attribute string
        item.put((String) "payload", AttributeValue.builder()
        		.s( 	
        			jsonElement.toString()).build()
        			);
        
        // 3. Capture system execution ingestion time for index filtering later
        item.put((String) "ingest_timestamp", AttributeValue.builder()
        		.n( 	
    				Long.valueOf( System.currentTimeMillis() ).toString()).build() 
        			);

        // Package up as a standard AWS SDK v2 WriteRequest bundle
        return WriteRequest.builder()
                .putRequest(PutRequest.builder()
                		.item( (Map<java.lang.String, AttributeValue>)
                				item).build())
                .build();
    }
}
