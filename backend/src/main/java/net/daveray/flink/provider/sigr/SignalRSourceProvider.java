package net.daveray.flink.provider.sigr;

import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Configuration;
import org.springframework.stereotype.Component;

import com.google.gson.Gson;
import com.microsoft.signalr.HubConnection;
import com.microsoft.signalr.HubConnectionBuilder;

import net.daveray.flink.provider.FlinkSourceProvider;

@Configuration
@Component
@Qualifier("signalr-source-provider")
public class SignalRSourceProvider implements FlinkSourceProvider {

    // Point this to the Market Hub URL: https://rtc.topstepx.com/hubs/market
    @Value("${projectx.signalr-market-endpoint}")
    private String marketHubUrl;

    @Value("${projectx.session-token}")
    private String sessionToken;

    @Value("${projectx.contract-id:CON.F.US.EP.U25}")
    private String contractId;
    
    // Add these new configured properties to catch connection drops 
    @Value("${projectx.signalr-connect-timeout-ms:15000}")
    private int connectTimeoutMs;

    @Value("${projectx.signalr-keep-alive-ms:15000}")
    private int keepAliveMs;    
    
    @Value("${projectx.stream-throttle-ms:5000}")
    private long streamThrottleMs;       
    
    @Override
    public String getSourceName() {
        return "SignalRMarketSourceProvider";
    }

    @Override
    public SourceFunction<String> getSource() {
        // Format URL with access token query parameter
        String url = this.marketHubUrl + "?access_token=" + this.sessionToken;
        System.out.println("SourceFunction.getSource.marketHubUrl: "+url);
        
        //return new SignalRMarketSource(url, this.contractId);
        
        return new SignalRMarketSource(url, this.contractId, this.connectTimeoutMs, this.keepAliveMs, this.streamThrottleMs);
    }

    // --- Custom Flink Source for Market Hub ---
    private static class SignalRMarketSource implements SourceFunction<String> {
        private final String hubUrl;
        private final String contractId;
        private final int connectTimeout;
        private final int keepAlive;
        private final long throttleMs;
        private volatile boolean isRunning = true;
        private transient HubConnection hubConnection;
        // Thread-safe map tracking the last emitted timestamp per contract symbol
        private transient java.util.concurrent.ConcurrentHashMap<String, Long> lastEmittedMap;

        public SignalRMarketSource(String hubUrl, String contractId, int connectTimeout, int keepAlive, long throttleMs) {
            this.hubUrl = hubUrl;
            this.contractId = contractId;
            this.connectTimeout = connectTimeout;
            this.keepAlive = keepAlive;
            this.throttleMs = throttleMs;
        }

        
        /**
         * Thread-safe rate limiter gate. Evaluates if enough time has passed 
         * since the last message collection for this specific contract symbol.
         */
        private boolean shouldAllowEmit(String symbol) {
            if (symbol == null) return true; // Fallback rule for safe collection
            
            long currentTime = System.currentTimeMillis();
            // Atomically compute or update the timestamp window
            Long lastTime = lastEmittedMap.get(symbol);
            
            if (lastTime == null || (currentTime - lastTime >= throttleMs)) {
                lastEmittedMap.put(symbol, currentTime);
                return true;
            }
            return false;
        }        
        
        
        @Override
        public void run(SourceContext<String> ctx) throws Exception {
            System.out.println("SignalRMarketSource.run.hubUrl: "+hubUrl);
            
            this.lastEmittedMap = new java.util.concurrent.ConcurrentHashMap<>();
            this.hubConnection = HubConnectionBuilder.create(hubUrl).build();
            this.hubConnection.setKeepAliveInterval(keepAlive);

            // 1. Register handlers for Market Hub events
           //hubConnection.on("GatewayTrade", (String gatewayTrade, Map<String, Object> tradeJson) -> {
            hubConnection.on("GatewayTrade", (String gatewayTrade, Object tradeJson) -> {
            	System.out.println("DEBUG - gatewayTrade gatewayTrade: " + gatewayTrade);
            	System.out.println("DEBUG - gatewayTrade tradeJson: " + tradeJson);
            	
                // Only pass downstream if our rate limiter allows it for this symbol            	
            	if(shouldAllowEmit(gatewayTrade)) {
	                String jsonString = new Gson().toJson(tradeJson);
	                System.out.println("DEBUG - gatewayTrade jsonString: " + jsonString);
	                
	                synchronized (ctx.getCheckpointLock()) {
	                    // You can combine them or just collect the payload JSON blob
	                    ctx.collect(jsonString); 
	                }
            	}
            	
            }, String.class, Object.class);

            hubConnection.on("GatewayQuote", (String gatewayQuote, Object quoteJson) -> {
            	System.out.println("DEBUG - GatewayQuote gatewayQuote: " + gatewayQuote);
                System.out.println("DEBUG - GatewayQuote quoteJson: " + quoteJson);
                
                //rate limiter check
                if(shouldAllowEmit(gatewayQuote)) {
	                String jsonString = new Gson().toJson(quoteJson);
	                System.out.println("DEBUG - GatewayQuote jsonString: " + jsonString);
	
	                synchronized (ctx.getCheckpointLock()) {
	                    // You can combine them or just collect the payload JSON blob
	                    ctx.collect(jsonString); 
	                }
                }
                
            }, String.class, Object.class);

            // 2. Start the connection
            hubConnection.start().blockingAwait();

            // 3. CRITICAL: Invoke subscriptions after connecting
            hubConnection.invoke("SubscribeContractTrades", contractId);
            hubConnection.invoke("SubscribeContractQuotes", contractId);

            while (isRunning && hubConnection.getConnectionState() == com.microsoft.signalr.HubConnectionState.CONNECTED) {
                Thread.sleep(100);
            }
        }

        @Override
        public void cancel() {
            this.isRunning = false;
            if (this.hubConnection != null) {
                try {
                    hubConnection.invoke("UnsubscribeContractTrades", contractId);
                } catch (Exception ignored) {}
                this.hubConnection.stop();
            }
        }
    }
}