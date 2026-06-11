package net.daveray.flink.provider.file;

import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Configuration;
import org.springframework.stereotype.Component;

import net.daveray.flink.provider.FlinkSourceProvider;

import java.io.BufferedReader;
import java.io.FileReader;

@Configuration
@Component
//@SourceType("file-backtest-source-provider")
@Qualifier("file-backtest-source-provider")
public class FileBacktestSourceProvider implements FlinkSourceProvider {

    @Value("${backtest.filepath}")
    private String backtestFilepath;

    @Override
    public String getSourceName() {
        return "FileBacktestSourceProvider";
    }

    @Override
    public SourceFunction<String> getSource() {
        // Pass only the string configuration path, not the entire Spring bean
        return new FileLineReaderSource(this.backtestFilepath);
    }

}

