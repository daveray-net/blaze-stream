package net.daveray.rest;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationContext;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import net.daveray.flink.pipeline.StreamingJson;

@RestController
class BlazeRestController {

	final ApplicationContext applicationContext;

	BlazeRestController(ApplicationContext applicationContext) {
		this.applicationContext = applicationContext;
	}
	
	@Autowired
	ExecutorService executorService;
	ExecutorService executorService(ExecutorService executorService) {
        this.executorService = executorService;
        return executorService;
    }	

	@Autowired
	StreamingJson streamingJson;
	StreamingJson streamingJson(StreamingJson streamingJson) {
        this.streamingJson = streamingJson;
        return streamingJson;
    }	
	
	@GetMapping("/api/data/stream")
	public ResponseEntity<String> getstream() {
				
        try {
        	this.executorService.execute(
        			this.streamingJson
        			); 
        	System.out.println("executorService: "+executorService);
        	System.out.println("streamingJson: "+streamingJson);
        	System.out.println("executorService.execute(streamingJson)");
        } catch (RejectedExecutionException e) {
            // Returns an HTTP 429 Too Many Requests if the queue fills up
            return ResponseEntity.status(429).body("Too Many Requests: Server busy. Please try again later.");
        } catch (Exception e){
            return ResponseEntity.status(503).body("Service Unavailable");
        }
        
		return ResponseEntity.ok("Stream processed successfully");
	}

	@GetMapping("/api/hello")
	public String hello() {
		return "Hello from Spring Boot 3 + Java 17! Ready for full-stack demo 🚀";
	}

	@GetMapping("/api/health")
	public String health() {
		return "Backend is healthy - " + java.time.LocalDateTime.now();
	}
}
