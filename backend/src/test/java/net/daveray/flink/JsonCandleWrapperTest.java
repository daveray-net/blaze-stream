package net.daveray.flink;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import net.daveray.flink.transformer.JsonCandleWrapper;

import java.util.ArrayList;
import java.util.List;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class JsonCandleWrapperTest {

    @Test
    @DisplayName("Should parse parsed string arrays and convert them into clean serialized JSON strings")
    public void testJsonMappingAndSerialization() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        // Prepare mock token array matching parsed aggregator output
        List<String[]> inputData = new ArrayList<>();
        inputData.add(new String[]{ "2026-06-08 05:46:00-04:00", "250.0", "240.0", "242.0", "248.0", "500" });

        DataStream<String[]> sourceStream = env.fromCollection(inputData);
        JsonCandleWrapper wrapper = new JsonCandleWrapper();

        DataStream<String> resultStream = wrapper.transform(sourceStream);

        List<String> results = new ArrayList<>();
        resultStream.executeAndCollect().forEachRemaining(results::add);

        assertEquals(1, results.size());
        String jsonResult = results.get(0);

        // Verify key structural properties are cleanly serialized inside the JSON output string
        assertTrue(jsonResult.contains("\"date\":\"2026-06-08 05:46:00-04:00\""));
        assertTrue(jsonResult.contains("\"high\":\"250.0\""));
        assertTrue(jsonResult.contains("\"low\":\"240.0\""));
        assertTrue(jsonResult.contains("\"open\":\"242.0\""));
        assertTrue(jsonResult.contains("\"close\":\"248.0\""));
        assertTrue(jsonResult.contains("\"volume\":\"500\""));
    }
}

