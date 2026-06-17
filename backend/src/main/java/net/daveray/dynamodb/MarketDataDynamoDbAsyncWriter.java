package net.daveray.dynamodb;

import java.util.HashMap;
import java.util.Map;

import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.connector.dynamodb.sink.DynamoDbWriteRequest;
import org.apache.flink.connector.dynamodb.sink.DynamoDbWriteRequestType;

public class MarketDataDynamoDbAsyncWriter {

	    public <k,v> DynamoDbWriteRequest apply(String jsonElement, SinkWriter.Context context) {
	        // Use a generic Object map to hold field values, bypassing AWS SDK models completely
	        Map<String, Object> item = new HashMap<>();

	        // 1. Generate unique string key identifier
	        Map<String, String> idMap = new HashMap<>();
	        idMap.put("s", java.util.UUID.randomUUID().toString());
	        item.put("id", idMap);

	        // 2. Map incoming raw JSON element text data block
	        Map<String, String> payloadMap = new HashMap<>();
	        payloadMap.put("s", jsonElement);
	        item.put("payload", payloadMap);

	        // 3. Map system ingestion time number value
	        Map<String, String> timestampMap = new HashMap<>();
	        timestampMap.put("n", String.valueOf(System.currentTimeMillis()));
	        item.put("ingest_timestamp", timestampMap);

	        // Hand the generic structural map directly over to the Flink request builder
	        return DynamoDbWriteRequest.builder()
	                .setType(DynamoDbWriteRequestType.PUT)
	                .setItem((Map) item)
	                .build();
	    }
	}
