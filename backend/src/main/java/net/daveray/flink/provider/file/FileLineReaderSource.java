package net.daveray.flink.provider.file;

import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Configuration;
import org.springframework.stereotype.Component;
import java.io.BufferedReader;
import java.io.FileReader;
import java.io.Serializable;

// Making this class STATIC fixes the Flink pipeline serialization error
public class FileLineReaderSource implements Serializable, SourceFunction<String> {
    private final String filepath;
    private volatile boolean isRunning = true;
    public FileLineReaderSource(String filepath) {
        this.filepath = filepath;
    }

    @Override
    public void run(SourceContext<String> ctx) throws Exception {
        try (BufferedReader br = new BufferedReader(new FileReader(filepath))) {
            String line;
            while (isRunning && (line = br.readLine()) != null) {
                synchronized (ctx.getCheckpointLock()) {
                    ctx.collect(line);
                }
                Thread.sleep(10); // Throttling
            }
        }
    }

    @Override
    public void cancel() {
        isRunning = false;
    }
}
