package net.daveray.redis;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import java.util.Properties;

@Configuration
public class RedisConfiguration {
	
    @Value("${redis.url}")
    private String redisUrl;

    @Value("${redis.channel}")
    private String redisChannel;	
    
	Properties properties = new Properties();

    /**
     * 
     * @return properties;
     */
    @Bean
	@ConfigurationProperties(prefix = "redis")
	Properties redisProperties() {
	    return properties;
	}
}
