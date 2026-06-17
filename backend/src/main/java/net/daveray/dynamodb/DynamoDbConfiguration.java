package net.daveray.dynamodb;

import java.net.URI;
import java.util.Properties;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import jakarta.annotation.PostConstruct;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeDefinition;
import software.amazon.awssdk.services.dynamodb.model.CreateTableRequest;
import software.amazon.awssdk.services.dynamodb.model.DescribeTableRequest;
import software.amazon.awssdk.services.dynamodb.model.KeySchemaElement;
import software.amazon.awssdk.services.dynamodb.model.KeyType;
import software.amazon.awssdk.services.dynamodb.model.ProvisionedThroughput;
import software.amazon.awssdk.services.dynamodb.model.ResourceNotFoundException;
import software.amazon.awssdk.services.dynamodb.model.ScalarAttributeType;

@Configuration
public class DynamoDbConfiguration {
	
	Properties properties = new Properties();
	
    @Value("${dynamodb.aws.region}")
    private String region;

    @Value("${dynamodb.aws.endpoint}")
    private String endpoint;

    @Value("${dynamodb.aws.credentials.provider}")
    private String provider;

    @Value("${dynamodb.aws.credentials.provider.basic.accesskeyid}")
    private String accessKeyId;

    @Value("${dynamodb.aws.credentials.provider.basic.secretkey}")
    private String secretAccessKey;
	
	
	
	@Bean
	@ConfigurationProperties(prefix = "dynamodb")
	java.util.Properties dynamoDbProperties() {
	    return properties;
	}


    /**
     * Runs automatically when Spring Boots up. Creates the required local table 
     * if it's missing so the Flink Sink writer won't crash!
     */
    @PostConstruct
    public void verifyAndCreateLocalTable() {
        System.out.println(">>> Checking local DynamoDB container for 'Market_History' table...");
        
        // Build a temporary local validation client using your existing configuration fields
        try (DynamoDbClient client = DynamoDbClient.builder()
                .endpointOverride(URI.create( endpoint )) 
                .region(Region.of(region))
                .credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create(accessKeyId, secretAccessKey)))
                .build()) {
            
            // 1. Try to describe the table to see if it exists
            client.describeTable(DescribeTableRequest.builder().tableName("Market_History").build());
            System.out.println(">>> Verification complete: Table 'Market_History' exists and is ready.");
            
        } catch (ResourceNotFoundException e) {
            System.out.println(">>> Table 'Market_History' not found. Provisioning local table structure...");
            
            // 2. Table was missing, initialize a fallback client to execute the creation blueprint
            try (DynamoDbClient client = DynamoDbClient.builder()
                    .endpointOverride(URI.create(endpoint))
                    .region(Region.of(region))
                    .credentialsProvider(StaticCredentialsProvider.create(
                            AwsBasicCredentials.create(accessKeyId, secretAccessKey)))
                    .build()) {
                
                // Construct the strict schema template required by your element converter class
                client.createTable(CreateTableRequest.builder()
                        .tableName("Market_History")
                        .keySchema(KeySchemaElement.builder()
                                .attributeName("id")
                                .keyType(KeyType.HASH)
                                .build())
                        .attributeDefinitions(AttributeDefinition.builder()
                                .attributeName("id")
                                .attributeType(ScalarAttributeType.S)
                                .build())
                        .provisionedThroughput(ProvisionedThroughput.builder()
                                .readCapacityUnits(5L)
                                .writeCapacityUnits(5L)
                                .build())
                        .build());
                
                System.out.println(">>> Success! Table 'Market_History' has been auto-provisioned.");
            } catch (Exception ex) {
                System.err.println(">>> Critical: Failed to auto-create table layout: " + ex.getMessage());
            }
        } catch (Exception e) {
            System.err.println(">>> Connection warning during table initialization: " + e.getMessage());
        }
    }



}




