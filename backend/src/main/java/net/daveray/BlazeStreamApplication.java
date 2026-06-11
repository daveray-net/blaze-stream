package net.daveray;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@SpringBootApplication
public class BlazeStreamApplication {

    public static void main(String[] args) {
        SpringApplication.run(BlazeStreamApplication.class, args);
    }
}

@RestController
class HelloController {

    @GetMapping("/api/hello")
    public String hello() {
        return "Hello from Spring Boot 3 + Java 17! Ready for full-stack demo 🚀";
    }

    @GetMapping("/api/health")
    public String health() {
        return "Backend is healthy - " + java.time.LocalDateTime.now();
    }
}

