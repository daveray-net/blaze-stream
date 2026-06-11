package net.daveray.flink.transformer;

import org.apache.flink.streaming.api.datastream.DataStream;
import java.io.Serializable;

/**
 * Common abstraction for data stream manipulations within the pipeline.
 * Allows adding sequential operations dynamically.
 */
public interface Transformer<I, O> extends Serializable {
    DataStream<O> transform(DataStream<I> inputStream);
}
