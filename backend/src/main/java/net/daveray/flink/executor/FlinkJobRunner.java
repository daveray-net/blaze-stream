package net.daveray.flink.executor;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.PrintSinkFunction;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import net.daveray.flink.pipeline.Orchestrator;
import net.daveray.flink.provider.FlinkSourceProvider;
import net.daveray.flink.provider.FlinkSourceProviderFactory;

/**
 * Standard service framework tasked with starting structural execution engines
 * using supplied dynamic orchestrators.
 */
@Component
public class FlinkJobRunner {

    @Autowired
    private StreamExecutionEnvironment streamExecutionEnvironment;

    @Autowired
    private FlinkExecutor flinkExecutor;

    @Autowired
    FlinkSourceProviderFactory providerFactory;

    //@Value("${flink.source-provider}")
    //private String sourceName;

    @SuppressWarnings("unchecked")
    public void supply(Orchestrator orchestrator) {
        try {
            System.out.println("FlinkJobRunner:: Launching pipelines using orchestrator parameters...");
            // Load custom dynamic environment context sources cleanly
            FlinkSourceProvider sourceProvider = providerFactory.getProvider();
            DataStream<String> inputStream = streamExecutionEnvironment.addSource(sourceProvider.getSource());

            // Sequence data records across the transformer orchestrator chain
            DataStream<String> processedStream = (DataStream<String>) orchestrator.process(inputStream);

            processedStream.addSink(new PrintSinkFunction<>());
            flinkExecutor.execute(streamExecutionEnvironment, "Market-Ingest-Pipeline-Refactored");

        } catch (Exception e) {
            System.err.println("Pipeline engine failed during execution layout: " + e.getMessage());
        }
    }
}
