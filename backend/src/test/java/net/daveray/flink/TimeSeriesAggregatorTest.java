package net.daveray.flink;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import net.daveray.flink.transformer.TimeSeriesAggregator;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

public class TimeSeriesAggregatorTest {

    @Test
    @DisplayName("Should successfully aggregate mixed 1m and 2m candlestick streams using look-back time state")
    public void testTimeSeriesAggregation() throws Exception {
        // Arrange
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        List<String> inputData = new ArrayList<>();
        // 1m Bar A - Starts at 05:46 (Gets buffered in state)
        inputData.add("2026-06-08 05:46:00-04:00\t29224.75\t29221.5\t29229.75\t29225.0\t125");
        // 1m Bar B - Arrives at 05:47 (Delta is 1m -> Aggregates with Bar A and emits immediately!)
        inputData.add("2026-06-08 05:47:00-04:00\t29224.5\t29218.5\t29229.0\t29225.75\t126");
        // 2m Bar C - Arrives at 05:48 (State is empty -> Gets buffered in state)
        inputData.add("2026-06-08 05:48:00-04:00\t29229.5\t29220.5\t29233.5\t29224.0\t297");
        // Future Flush Bar D - Arrives at 05:50 (Delta is 2m -> Emits Bar C cleanly!)
        inputData.add("2026-06-08 05:50:00-04:00\t29230.0\t29220.0\t29230.0\t29225.0\t100");

        DataStream<String> sourceStream = env.fromCollection(inputData);
        TimeSeriesAggregator aggregator = new TimeSeriesAggregator();

        // Act
        DataStream<String[]> resultStream = aggregator.transform(sourceStream);

        List<String[]> results = new ArrayList<>();
        resultStream.executeAndCollect().forEachRemaining(results::add);

        // Assert
        assertNotNull(results);

        // Output 0 must be the combined 1-minute entries (Bar A + Bar B) completed at 05:47
        String[] aggregatedBar = results.get(0);
        assertEquals("2026-06-08 05:47:00-04:00", aggregatedBar[0]);
        assertEquals("29224.75", aggregatedBar[1]); // Math.max high
        assertEquals("29218.5", aggregatedBar[2]);  // Math.min low
        assertEquals("29229.75", aggregatedBar[3]); // Original Bar A open
        assertEquals("29225.75", aggregatedBar[4]); // Latest Bar B close
        assertEquals("251", aggregatedBar[5]);      // Volume sum (125 + 126)

        // Output 1 must be the standalone 2-minute entry (Bar C) flushed out cleanly by Bar D
        String[] standard2mBar = results.get(1);
        assertEquals("2026-06-08 05:48:00-04:00", standard2mBar[0]);
        assertEquals("297", standard2mBar[5]); // Original volume stays intact
    }

    @Test
    @DisplayName("Should successfully ignore dirty lines and the file header row starting with Date")
    public void testFileHeaderFiltering() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        List<String> mixedData = new ArrayList<>();
        mixedData.add("Date\tHigh\tLow\tOpen\tClose\tVolume");
        mixedData.add("# Comment line");
        mixedData.add("2026-06-08 05:46:00-04:00\t29224.75\t29221.5\t29229.75\t29225.0\t125");
        mixedData.add("2026-06-08 05:48:00-04:00\t29229.5\t29220.5\t29233.5\t29224.0\t297"); // 2m delta forces emission

        DataStream<String> sourceStream = env.fromCollection(mixedData);
        TimeSeriesAggregator aggregator = new TimeSeriesAggregator();

        DataStream<String[]> resultStream = aggregator.transform(sourceStream);

        List<String[]> results = new ArrayList<>();
        resultStream.executeAndCollect().forEachRemaining(results::add);

        // Header and comments dropped completely; only the first valid row gets emitted by the time jump
        assertEquals(1, results.size());
        assertEquals("2026-06-08 05:46:00-04:00", results.get(0)[0]);
    }
}
