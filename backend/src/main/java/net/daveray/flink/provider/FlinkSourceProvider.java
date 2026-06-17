package net.daveray.flink.provider;

import org.apache.flink.streaming.api.functions.source.SourceFunction;

public interface FlinkSourceProvider {
    SourceFunction<String> getSource();
    String getSourceName();
}
