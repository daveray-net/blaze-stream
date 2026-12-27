package net.daveray;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.ThreadPoolExecutor;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.stereotype.Component;

import jakarta.annotation.PreDestroy;

@SpringBootApplication
public class BlazeStreamApplication {
	
    //private String sessionToken="";	

    public static void main(String[] args) {
        SpringApplication.run(BlazeStreamApplication.class, args);
    }
    
//    @Bean
//    public ApplicationRunner startupCheck( @Value("${projectx.session-token}") String sessionToken ) {
//        System.out.println("ApplicationRunner.startupCheck: ");
//
//        return args -> {
//            System.out.println("SESSION_TOKEN: " + sessionToken);
//        };
//    }
    
	public ExecutorService executorService; 
   
	@Bean 
    ExecutorService streamExecutor() {
    	
    	this.executorService = new ThreadPoolExecutor(
                1, 1,
                0L, TimeUnit.MILLISECONDS,
                new LinkedBlockingQueue<>(100),
                r -> {
                    Thread t = new Thread(r);
                    t.setDaemon(true);
                    t.setName("stream-worker-");
                    return t;
                },
                new ThreadPoolExecutor.AbortPolicy()
        );
    	return executorService;
    }
    
    @PreDestroy
    public void shutdownExecutor() {
    	executorService.shutdown();
        try {
            if (!executorService.awaitTermination(5, TimeUnit.SECONDS)) {
            	executorService.shutdownNow();
            }
        } catch (InterruptedException e) {
        	executorService.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
    
}


