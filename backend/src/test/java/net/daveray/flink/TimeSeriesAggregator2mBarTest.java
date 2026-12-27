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

public class TimeSeriesAggregator2mBarTest {

	    @Test
	    @DisplayName("Should successfully aggregate mixed 1m and 2m candlestick streams into even timestamps")
	    public void testTimeSeriesAggregation() throws Exception {
	        // Arrange
	        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
	        env.setParallelism(1);

	        List<String> inputData = new ArrayList<>();
	        
	        // 1m Bar A - Starts at 05:45 (ODD minute -> Gets buffered in state)
	        inputData.add("2026-06-08 05:45:00-04:00\t29224.75\t29221.5\t29229.75\t29225.0\t125");
	        
	        // 1m Bar B - Arrives at 05:46 (EVEN minute, Delta 1m -> Aggregates with Bar A and emits with EVEN stamp!)
	        inputData.add("2026-06-08 05:46:00-04:00\t29224.5\t29218.5\t29229.0\t29225.75\t126");
	        
	        // 2m Bar C - Arrives at 05:48 (EVEN minute -> Gets buffered in state because it's a new sequence baseline)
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
	        assertEquals(2, results.size(), "Should output exactly 2 aggregated even-minute bars");

	        // Output 0: Combined 1-minute entries (Bar A + Bar B) completed at the EVEN minute 05:46
	        String[] aggregatedBar = results.get(0);
	        assertEquals("2026-06-08 05:46:00-04:00", aggregatedBar[0], "Timestamp must be aligned to the even minute");
	        assertEquals("29224.75", aggregatedBar[1]); // Math.max high
	        assertEquals("29218.5", aggregatedBar[2]);  // Math.min low
	        assertEquals("29229.75", aggregatedBar[3]); // Original Bar A open
	        assertEquals("29225.75", aggregatedBar[4]); // Latest Bar B close
	        assertEquals("251", aggregatedBar[5]);      // Volume sum (125 + 126)

	        // Output 1: Standalone 2-minute entry (Bar C) flushed out cleanly by Bar D at the EVEN minute 05:48
	        String[] standard2mBar = results.get(1);
	        assertEquals("2026-06-08 05:48:00-04:00", standard2mBar[0], "Timestamp must remain even");
	        assertEquals("297", standard2mBar[5]);       // Original volume stays intact
	    }

	    @Test
	    @DisplayName("Should successfully ignore dirty lines and ignore orphan even-minute bars at start of stream")
	    public void testFileHeaderFilteringAndEvenStartDrop() throws Exception {
	        // Arrange
	        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
	        env.setParallelism(1);

	        List<String> mixedData = new ArrayList<>();
	        mixedData.add("Date\tHigh\tLow\tOpen\tClose\tVolume");
	        mixedData.add("# Comment line");
	        
	        // This bar starts on an EVEN minute with empty state. The logic drops it to prevent an odd-aggregated sequence.
	        mixedData.add("2026-06-08 05:46:00-04:00\t29224.75\t29221.5\t29229.75\t29225.0\t125");
	        
	        // This bar starts on an ODD minute. It buffers.
	        mixedData.add("2026-06-08 05:47:00-04:00\t29224.75\t29221.5\t29229.75\t29225.0\t125");
	        
	        // Time jump of 2 minutes (05:49 is odd). Emits the buffered 05:47 bar.
	        mixedData.add("2026-06-08 05:49:00-04:00\t29229.5\t29220.5\t29233.5\t29224.0\t297"); 

	        DataStream<String> sourceStream = env.fromCollection(mixedData);
	        TimeSeriesAggregator aggregator = new TimeSeriesAggregator();

	        // Act
	        DataStream<String[]> resultStream = aggregator.transform(sourceStream);
	        List<String[]> results = new ArrayList<>();
	        resultStream.executeAndCollect().forEachRemaining(results::add);

	        // Assert
	        // Header, comments, and the orphan even bar (05:46) are dropped. Only 05:47 is flushed.
	        assertEquals(1, results.size(), "Only the valid odd bar flushed by the time jump should be emitted");
	        assertEquals("2026-06-08 05:47:00-04:00", results.get(0)[0]);
	    }
	}
