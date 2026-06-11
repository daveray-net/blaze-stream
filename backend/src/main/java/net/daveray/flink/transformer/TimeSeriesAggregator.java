package net.daveray.flink.transformer;

import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.util.Collector;

import java.time.Duration;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;

public class TimeSeriesAggregator implements Transformer<String, String[]> {
    private static final long serialVersionUID = 1L;

    @Override
    public DataStream<String[]> transform(DataStream<String> inputStream) {
        return inputStream
            .filter(data -> data != null
                    && !data.trim().isEmpty()
                    && !data.startsWith("#")
                    && !data.toLowerCase().startsWith("date"))
            .map(new MapFunction<String, String[]>() {
                private static final long serialVersionUID = 1L;
                @Override
                public String[] map(String line) throws Exception {
                    return line.split("\t");
                }
            })
            .keyBy(new KeySelector<String[], String>() {
                private static final long serialVersionUID = 1L;
                @Override
                public String getKey(String[] tokens) throws Exception {
                    return "MARKET_STREAM"; // Keep everything sequentially in one stream partition
                }
            })
            // Use Stateful FlatMap instead of raw Reducers to control exact emission timing
            .flatMap(new RichFlatMapFunction<String[], String[]>() {
                private static final long serialVersionUID = 1L;

                private transient ValueState<String[]> pendingBarState;
                private transient DateTimeFormatter formatter;

                @Override
                public void open(Configuration parameters) throws Exception {
                    // Initialize Flink's managed state buffer
                    ValueStateDescriptor<String[]> descriptor =
                        new ValueStateDescriptor<>("pending-bar-state", TypeInformation.of(String[].class));
                    pendingBarState = getRuntimeContext().getState(descriptor);
                    formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ssXXX");
                }

                @Override
                public void flatMap(String[] currentBar, Collector<String[]> out) throws Exception {
                    String[] pendingBar = pendingBarState.value();

                    // Base Case: If this is the absolute first bar in the file, buffer it and wait
                    if (pendingBar == null) {
                        pendingBarState.update(currentBar);
                        return;
                    }

                    // Parse timestamps to calculate the true time delta between candles
                    ZonedDateTime pendingTime = ZonedDateTime.parse(pendingBar[0].trim(), formatter);
                    ZonedDateTime currentTime = ZonedDateTime.parse(currentBar[0].trim(), formatter);
                    long minutesBetween = Duration.between(pendingTime, currentTime).toMinutes();

                    if (minutesBetween >= 2) {
                        // Case A: The buffered pending bar is already a finished 2-minute candle!
                        // Emit it immediately, and buffer the fresh incoming bar as the new baseline
                        out.collect(pendingBar);
                        pendingBarState.update(currentBar);
                    } else {
                        // Case B: The delta is 1 minute! Aggregate the two bars together
                        double high = Math.max(Double.parseDouble(pendingBar[1]), Double.parseDouble(currentBar[1]));
                        double low = Math.min(Double.parseDouble(pendingBar[2]), Double.parseDouble(currentBar[2]));
                        String open = pendingBar[3]; // Keep original opening price
                        String close = currentBar[4]; // Take latest closing price
                        long volume = Long.parseLong(pendingBar[5]) + Long.parseLong(currentBar[5]);

                        String[] aggregatedBar = new String[]{ currentBar[0], String.valueOf(high), String.valueOf(low), open, close, String.valueOf(volume) };

                        // Emit the complete aggregated 2-minute product immediately
                        out.collect(aggregatedBar);

                        // Clear the state buffer completely so the next record starts fresh
                        pendingBarState.clear();
                    }
                }
            });
    }
}
