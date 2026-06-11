package net.daveray.flink.provider.sigr;

import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Configuration;
import org.springframework.stereotype.Component;
import com.microsoft.signalr.HubConnection;
import com.microsoft.signalr.HubConnectionBuilder;

import net.daveray.flink.provider.FlinkSourceProvider;

/*@Component("signalr-source-provider")*/
@Configuration
@Component
//@SourceType("signalr-source-provider")
@Qualifier("signalr-source-provider")
public class SignalRSourceProvider implements FlinkSourceProvider {

    @Value("${projectx.signalr-endpoint}")
    private String hubUrl;


    @Override
    public String getSourceName() {
        return "SignalRSourceProvider";
    }

    @Override
    public SourceFunction<String> getSource() {
        return new SignalRSource(this.hubUrl); // Points to your existing inner class
    }

    // --- Custom Flink Source for SignalR ---
    private static class SignalRSource implements SourceFunction<String> {
        private final String hubUrl;
        private volatile boolean isRunning = true;
        private transient HubConnection hubConnection;

        public SignalRSource(String hubUrl) {
            this.hubUrl = hubUrl;
        }

        @Override
        public void run(SourceContext<String> ctx) throws Exception {
            this.hubConnection = HubConnectionBuilder.create(hubUrl).build();

            // Intercept messages and stream them directly into Flink's runtime environment
            hubConnection.on("ReceiveMessage", (message) -> {
                synchronized (ctx.getCheckpointLock()) {
                    ctx.collect(message);
                }
            }, String.class);

            hubConnection.start().blockingAwait();

            while (isRunning && hubConnection.getConnectionState() == com.microsoft.signalr.HubConnectionState.CONNECTED) {
                Thread.sleep(100);
            }
        }

        @Override
        public void cancel() {
            this.isRunning = false;
            if (this.hubConnection != null) {
                this.hubConnection.stop();
            }
        }
    }

}
