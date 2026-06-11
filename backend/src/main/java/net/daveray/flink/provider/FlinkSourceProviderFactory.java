package net.daveray.flink.provider;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.ApplicationContext;
import org.springframework.stereotype.Component;
import java.util.Map;

/**
 * Dynamic resolution factory that leverages Spring's ApplicationContext
 * to fetch the configured Flink source strategy at runtime without breaking IoC.
 */
@Component
public class FlinkSourceProviderFactory {

    @Autowired
    private ApplicationContext applicationContext;

    @Value("${flink.source-provider}")
    private String flinkSourceProviderConfig;

    @Value("${flink.source-provider-classname}")
    private String flinkSourceProviderClassname;

    private FlinkSourceProvider flinkSourceProvider;

    /**
     * Resolves and returns the matching provider implementation from the Spring context
     * using its configured bean name or qualifier token string.
     */
    public FlinkSourceProvider getProvider() {
        if (applicationContext == null) {
            throw new IllegalStateException("Spring ApplicationContext has not been initialized inside the Factory yet.");
        }
        if (flinkSourceProviderClassname == null) {
            throw new IllegalArgumentException("Provider configuration is not defined.");
        }

        try {
                Class sourceProviderClass = Class.forName(flinkSourceProviderClassname);
                flinkSourceProvider = (FlinkSourceProvider) applicationContext.getAutowireCapableBeanFactory().createBean(sourceProviderClass);
                System.out.println("sourceProviderClass="+sourceProviderClass);
                System.out.println("flinkSourceProvider="+flinkSourceProvider);

            return flinkSourceProvider;

        } catch (ClassNotFoundException e) {
            throw new IllegalArgumentException("Class.forName(...) cannot find on classpath: "
                + flinkSourceProviderClassname, e);
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("Could not find a valid FlinkSourceProvider bean matching name: "
                + flinkSourceProviderConfig, e);
        }
    }
}
