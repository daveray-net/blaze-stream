package net.daveray.flink;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import net.daveray.flink.pipeline.Orchestrator;
import net.daveray.flink.transformer.JsonCandleWrapper;
import net.daveray.flink.transformer.TimeSeriesAggregator;

import java.util.ArrayList;
import java.util.List;
import static org.junit.jupiter.api.Assertions.assertEquals;

public class OrchestratorTest {

    @Test
    @DisplayName("Should successfully sequence data transformations through chained orchestrator nodes")
    public void testOrchestratorChain() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        List<String> inputData = new ArrayList<>();
        // First bar: 05:46
        inputData.add("2026-06-08 05:46:00-04:00\t200.0\t100.0\t110.0\t190.0\t1000");
        // Second bar: 05:47 (1 minute delta triggers aggregation and output)
        inputData.add("2026-06-08 05:47:00-04:00\t210.0\t95.0\t190.0\t205.0\t1500");

        DataStream<String> sourceStream = env.fromCollection(inputData);

        // Build a combined pipeline execution layout
        Orchestrator orchestrator = new Orchestrator()
                .add(new TimeSeriesAggregator())
                .add(new JsonCandleWrapper());

        @SuppressWarnings("unchecked")
        DataStream<String> resultStream = (DataStream<String>) orchestrator.process(sourceStream);

        List<String> results = new ArrayList<>();
        resultStream.executeAndCollect().forEachRemaining(results::add);

        assertEquals(1, results.size());
    }
}

