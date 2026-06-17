package net.daveray.dynamodb;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.ScanRequest;
import software.amazon.awssdk.services.dynamodb.model.ScanResponse;

import java.net.URI;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertTrue;

public class DynamoDbVerificationTest {

    private static DynamoDbClient dynamoDbClient;
    private static final String TABLE_NAME = "Market_History";

    @BeforeAll
    static void setupTestDatabaseClient() {
        // Grab the container environment pointer, or fall back to localhost if running outside docker
        String endpoint = System.getenv("DYNAMODB_AWS_ENDPOINT");
        if (endpoint == null || endpoint.isEmpty()) {
            endpoint = "http://localhost:8000";
        }

        System.out.println(">>> Test Suite connecting to persistent target: " + endpoint);

        dynamoDbClient = DynamoDbClient.builder()
                .endpointOverride(URI.create(endpoint))
                .region(Region.US_EAST_1)
                .credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create("dummy", "dummy")
                ))
                .build();
    }

    @Test
    @DisplayName("Should successfully scan local DynamoDB table and confirm streaming data records are present")
    public void testTableDataIngestion() {
        System.out.println(">>> Scanning '" + TABLE_NAME + "' table for real-time streaming records...");

        ScanRequest scanRequest = ScanRequest.builder()
                .tableName(TABLE_NAME)
                .limit(5) // Extract a small sample slice for log validation
                .build();

        try {
            ScanResponse response = dynamoDbClient.scan(scanRequest);
            System.out.println(">>> Persistent Verification Success. Live item count: " + response.count());

            // Print the records out to your docker output stream to confirm conversion formatting
            response.items().forEach(item -> 
                System.out.println(">>> Ingested Stream Attribute Record: " + item.toString())
            );

            // Assert that the pipeline has pushed data into the table
            assertTrue(response.count() > 0, "Validation Failed: Table exists but contains 0 items!");

        } catch (Exception e) {
            System.err.println(">>> Table query error: " + e.getMessage());
            throw e;
        }
    }
}
