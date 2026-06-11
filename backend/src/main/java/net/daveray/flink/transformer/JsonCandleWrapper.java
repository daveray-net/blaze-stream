package net.daveray.flink.transformer;

import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;

import net.daveray.flink.pojo.CandlestickPojo;

//import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Map transformer executing tabular element transformations and Jackson serialization layers.
 */
public class JsonCandleWrapper implements Transformer<String[], String> {
    private static final long serialVersionUID = 1L;

    @Override
    public DataStream<String> transform(DataStream<String[]> inputStream) {
        return inputStream.map(new MapFunction<String[], String>() {
            private transient ObjectMapper mapper;

            @Override
            public String map(String[] tokens) throws Exception {
                if (mapper == null) {
                    mapper = new ObjectMapper();
                }
                String date = tokens[0].trim();
                String high = tokens[1].trim();
                String low = tokens[2].trim();
                String open = tokens[3].trim();
                String close = tokens[4].trim();
                String volume = tokens[5].trim();

                CandlestickPojo candlestick = new CandlestickPojo(date, high, low, open, close, volume);
                return mapper.writeValueAsString(candlestick);
            }
        });
    }
}
