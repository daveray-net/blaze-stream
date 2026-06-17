package net.daveray.redis;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import io.lettuce.core.RedisClient;
import io.lettuce.core.pubsub.StatefulRedisPubSubConnection;
import io.lettuce.core.pubsub.api.sync.RedisPubSubCommands;

public class LettucePubSubSink extends RichSinkFunction<String> {

    private static final long serialVersionUID = 1L;
    private final String redisUrl;
    private final String channel;

    private transient RedisClient redisClient;
    private transient StatefulRedisPubSubConnection<String, String> connection;
    private transient RedisPubSubCommands<String, String> syncCommands;

    public LettucePubSubSink(String redisUrl, String channel) {
        this.redisUrl = redisUrl;
        this.channel = channel;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        // Initialize the client and open a dedicated Pub/Sub connection
        this.redisClient = RedisClient.create(redisUrl);
        this.connection = redisClient.connectPubSub();
        this.syncCommands = connection.sync(); 
    }

    @Override
    public void invoke(String value, Context context) {
        try {
            // Non-blocking, high-performance publish over the shared connection
            syncCommands.publish(channel, value);
        } catch (Exception e) {
            System.err.println("Lettuce failed to publish: " + e.getMessage());
        }
    }

    @Override
    public void close() throws Exception {
        if (connection != null) {
            connection.close();
        }
        if (redisClient != null) {
            redisClient.shutdown();
        }
    }
}
