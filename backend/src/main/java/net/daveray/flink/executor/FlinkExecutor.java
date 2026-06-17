package net.daveray.flink.executor;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.springframework.context.ApplicationContext;
import org.springframework.stereotype.Component;

@Component
public class FlinkExecutor {

    private final ApplicationContext applicationContext;

    public FlinkExecutor(ApplicationContext applicationContext) {
        this.applicationContext = applicationContext;
    }

    public void execute(StreamExecutionEnvironment streamExecutionEnvironment, String jobName) throws Exception {
        // Capture Spring's active classloader layer
        ClassLoader springClassLoader = applicationContext.getClassLoader();

        // Force the active processing thread to hold onto Spring's dependencies
        Thread.currentThread().setContextClassLoader(springClassLoader);

        // Execute the pipeline within this unified context
        streamExecutionEnvironment.execute(jobName);
    }
}
