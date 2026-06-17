	package net.daveray.dynamodb;

	import java.util.HashMap;
	import java.util.Map;
	import java.util.UUID;
	import org.apache.flink.api.connector.sink2.SinkWriter;
	import org.apache.flink.connector.base.sink.writer.ElementConverter;
	import org.apache.flink.connector.dynamodb.sink.DynamoDbWriteRequest;
	import org.apache.flink.connector.dynamodb.sink.DynamoDbWriteRequestType;
	import net.daveray.flink.pojo.CandlestickPojo;
	import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
	//import com.fasterxml.jackson.databind.ObjectMapper;
	import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
	
	/**
	 * Parses incoming JSON data strings and breaks out individual POJO metrics 
	 * into distinct database attributes.
	 */
	public class MarketDataDynamoDbJsonConverter implements ElementConverter<String, DynamoDbWriteRequest> {

	    private static final long serialVersionUID = 1L;
	    
	    // Reuse a single transient instance mapper to minimize RAM overhead per row
	    private static final ObjectMapper mapper = new ObjectMapper();

	    @Override
	    public DynamoDbWriteRequest apply(String jsonElement, SinkWriter.Context context) {
	        Map<String, AttributeValue> item = new HashMap<>();

	        // 1. Mandatorily provision our unique primary index partition partition key string
	        item.put("id", AttributeValue.builder()
	                .s(UUID.randomUUID().toString())
	                .build());

	        try {
	            // 2. Deserialize the flat streaming JSON text packet directly back into your POJO blueprint
	            CandlestickPojo pojo = mapper.readValue(jsonElement, CandlestickPojo.class);

	            // 3. Break out individual object properties into standalone database attribute keys
	            item.put("date", AttributeValue.builder().s(pojo.date).build());
	            item.put("high", AttributeValue.builder().n(pojo.high).build());   // Map numbers as numeric N tags
	            item.put("low", AttributeValue.builder().n(pojo.low).build());     // Map numbers as numeric N tags
	            item.put("open", AttributeValue.builder().n(pojo.open).build());   // Map numbers as numeric N tags
	            item.put("close", AttributeValue.builder().n(pojo.close).build()); // Map numbers as numeric N tags
	            item.put("volume", AttributeValue.builder().n(pojo.volume).build()); // Map numbers as numeric N tags

	        } catch (Exception e) {
	            // Fallback safety layer: if data isn't structured JSON, save the raw text to a fallback column
	            item.put("payload", AttributeValue.builder().s(jsonElement).build());
	            System.err.println(">>> Converter warning parsing candle block values: " + e.getMessage());
	        }

	        // 4. Capture ingestion epoch execution metrics
	        item.put("ingest_timestamp", AttributeValue.builder()
	                .n(String.valueOf(System.currentTimeMillis()))
	                .build());

	        return DynamoDbWriteRequest.builder()
	                .setType(DynamoDbWriteRequestType.PUT)
	                .setItem(item)
	                .build();
	    }
	}


