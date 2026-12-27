package net.daveray.flink.transformer;

import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;

public class GatewayTradeTransformer implements Transformer<String, String> {
    private static final long serialVersionUID = 1L;

    @Override
    public DataStream<String> transform(DataStream<String> inputStream) {
        return inputStream.map(new MapFunction<String, String>() {
            private transient ObjectMapper mapper;
            private transient DateTimeFormatter formatter;

            @Override
            public String map(String jsonValue) throws Exception {
                if (mapper == null) {
                    mapper = new ObjectMapper();
                    formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ssXXX")
                            .withZone(ZoneId.of("America/New_York"));
                }

                JsonNode node = mapper.readTree(jsonValue);

                // Null-safe extractions with sensible defaults
                JsonNode tsNode = node.get("timestamp");
                String timestampStr = (tsNode != null && !tsNode.isNull()) ? tsNode.asText() : Instant.now().toString();

                // Check for price or fallback to bestBid / lastPrice
                JsonNode priceNode = node.has("price") ? node.get("price") :
                                     (node.has("lastPrice") ? node.get("lastPrice") : node.get("bestBid"));
                double price = (priceNode != null && !priceNode.isNull()) ? priceNode.asDouble() : 0.0;

                JsonNode volNode = node.get("volume");
                long volume = (volNode != null && !volNode.isNull()) ? volNode.asLong() : 0L;

                String formattedDatetime = formatter.format(Instant.parse(timestampStr));

                return String.format("%s\t%.2f\t%.2f\t%.2f\t%.2f\t%d",
                        formattedDatetime, price, price, price, price, volume);
            }
        });
    }
}
