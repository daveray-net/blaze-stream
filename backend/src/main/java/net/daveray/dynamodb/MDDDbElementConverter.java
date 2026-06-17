	package net.daveray.dynamodb;

	import java.util.HashMap;
	import java.util.Map;
	import java.util.UUID;
	import org.apache.flink.api.connector.sink2.SinkWriter;
	import org.apache.flink.connector.base.sink.writer.ElementConverter;
	import org.apache.flink.connector.dynamodb.sink.DynamoDbWriteRequest;
	import org.apache.flink.connector.dynamodb.sink.DynamoDbWriteRequestType;
	import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
	

	/**
	 * Correctly maps stream data directly to Flink's native sink wrapper container
	 */
	public class MDDDbElementConverter implements ElementConverter<String, DynamoDbWriteRequest> {

	    private static final long serialVersionUID = 1L;

	    @Override
	    public DynamoDbWriteRequest apply(String jsonElement, SinkWriter.Context context) {
	        Map<String, AttributeValue> item = new HashMap<>();

	        // 1. Generate a unique key identifier for your Dynamo row entry
	        item.put("id", AttributeValue.builder()
	                .s(UUID.randomUUID().toString())
	                .build());

	        // 2. Map the raw incoming JSON block into a document attribute string
	        item.put("payload", AttributeValue.builder()
	                .s(jsonElement)
	                .build());

	        // 3. Capture system execution ingestion time for index filtering later
	        item.put("ingest_timestamp", AttributeValue.builder()
	                .n(String.valueOf(System.currentTimeMillis()))
	                .build());

	        // CRITICAL FIX: Wrap your item payload directly inside Flink's native wrapper request object
	        return DynamoDbWriteRequest.builder()
	                .setType(DynamoDbWriteRequestType.PUT)
	                .setItem(item)
	                .build();
	    }
	}

	

