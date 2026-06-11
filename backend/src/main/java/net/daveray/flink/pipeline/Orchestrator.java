package net.daveray.flink.pipeline;

import org.apache.flink.streaming.api.datastream.DataStream;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import net.daveray.flink.transformer.Transformer;

/**
 * Batches a chain of transformers together and sequentially applies them
 * to an evolving Flink processing pipeline.
 */
public class Orchestrator implements Serializable {
    private static final long serialVersionUID = 1L;
    private final List<Transformer<?, ?>> transformers = new ArrayList<>();

    @SuppressWarnings("unchecked")
    public <I, O> Orchestrator add(Transformer<I, O> transformer) {
        this.transformers.add(transformer);
        return this;
    }

    @SuppressWarnings("unchecked")
    public DataStream<?> process(DataStream<String> initialStream) {
        DataStream<?> currentStream = initialStream;
        for (Transformer<?, ?> transformer : transformers) {
            currentStream = ((Transformer<Object, Object>) transformer).transform((DataStream<Object>) currentStream);
        }
        return currentStream;
    }
}
