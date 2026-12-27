package net.daveray.flink.pipeline;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import net.daveray.flink.executor.FlinkJobRunner;
import net.daveray.flink.transformer.JsonCandleWrapper;
import net.daveray.flink.transformer.TimeSeriesAggregator;
import net.daveray.flink.transformer.GatewayTradeTransformer;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Refactored lifecycle hook layer initializing orchestration chains on boot.
 */
@Component
public class StreamingJson implements Runnable {
    private final ExecutorService executor = Executors.newSingleThreadExecutor();

    @Autowired
    private FlinkJobRunner jobRunner;

    //@Override
    //@EventListener(ApplicationReadyEvent.class)
    public void run() {
        executor.submit(() -> {
            // Build the processing pipeline step-by-step
        	System.out.println("StreamingJson:: new Orchestrator()");

            Orchestrator orchestrator = new Orchestrator()
            	.add(new GatewayTradeTransformer()) // Step 0: Map raw ProjectX GatewayTrade JSON into your tabular format
                .add(new TimeSeriesAggregator()) // Step 1: Align times to 2m windows
                .add(new JsonCandleWrapper());   // Step 2: Format and wrap into JSON

            // Hand the configured pipeline over to the Flink runner
            jobRunner.supply(orchestrator);
        	System.out.println("StreamingJson:: jobRunner.supply(orchestrator)");
        });
    }
}
