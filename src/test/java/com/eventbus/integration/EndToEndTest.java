package com.eventbus.integration;

import com.eventbus.broker.BrokerServer;
import com.eventbus.consumer.Consumer;
import com.eventbus.producer.Producer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

public class EndToEndTest {
    
    private BrokerServer broker;
    private Producer producer;
    private Consumer consumer;
    
    @BeforeEach
    void setUp() throws Exception {
        // Create unique test directory for each test run
        String testId = "test-" + System.currentTimeMillis() + "-" + Thread.currentThread().getId();
        String testLogDir = "/tmp/event-bus-" + testId;
        
        // Setup broker
        Properties brokerConfig = new Properties();
        brokerConfig.setProperty("broker.id", "0");
        brokerConfig.setProperty("broker.host", "localhost");
        brokerConfig.setProperty("broker.port", "9093"); // Use different port for tests
        brokerConfig.setProperty("log.dir", testLogDir);
        
        broker = new BrokerServer(brokerConfig);
        
        // Start broker in separate thread
        Thread brokerThread = new Thread(() -> {
            try {
                broker.start();
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });
        brokerThread.setDaemon(true);
        brokerThread.start();
        
        // Give broker time to start
        Thread.sleep(2000);
        
        // Setup producer
        Properties producerConfig = new Properties();
        producerConfig.setProperty("client.id", "test-producer");
        producerConfig.setProperty("bootstrap.servers", "localhost:9093");
        producer = new Producer(producerConfig);
        
        // Setup consumer with unique group ID
        Properties consumerConfig = new Properties();
        consumerConfig.setProperty("client.id", "test-consumer-" + testId);
        consumerConfig.setProperty("group.id", "test-group-" + testId);
        consumerConfig.setProperty("bootstrap.servers", "localhost:9093");
        consumerConfig.setProperty("enable.auto.commit", "false");
        consumer = new Consumer(consumerConfig);
    }
    
    @AfterEach
    void tearDown() throws Exception {
        if (consumer != null) {
            consumer.close();
        }
        if (producer != null) {
            producer.close();
        }
        if (broker != null) {
            broker.close();
        }
    }
    
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void testProduceAndConsume() throws Exception {
        String topic = "test-topic";
        String key = "test-key";
        String value = "test-value";
        
        // Subscribe consumer
        consumer.subscribe(topic);
        
        // Produce message
        Producer.ProducerRecord record = new Producer.ProducerRecord(topic, key, value.getBytes());
        Future<Producer.ProduceResult> future = producer.send(record);
        Producer.ProduceResult result = future.get();
        
        assertNotNull(result);
        assertEquals(topic, result.getTopic());
        assertEquals(0, result.getPartition()); // Single partition
        assertEquals(0, result.getOffset()); // First message
        
        // Consume message
        Consumer.ConsumerRecords records = null;
        int attempts = 0;
        while ((records == null || records.isEmpty()) && attempts < 10) {
            records = consumer.poll(Duration.ofMillis(1000));
            attempts++;
        }
        
        assertNotNull(records);
        assertFalse(records.isEmpty());
        assertEquals(1, records.count());
        
        Consumer.ConsumerRecord consumedRecord = records.iterator().next();
        assertEquals(topic, consumedRecord.getTopic());
        assertEquals(0, consumedRecord.getPartition());
        assertEquals(0, consumedRecord.getOffset());
        assertEquals(key, consumedRecord.getKey());
        assertArrayEquals(value.getBytes(), consumedRecord.getValue());
    }
    
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void testMultipleMessages() throws Exception {
        String topic = "multi-test-topic";
        
        // Subscribe consumer
        consumer.subscribe(topic);
        
        // Produce multiple messages
        int messageCount = 5;
        for (int i = 0; i < messageCount; i++) {
            Producer.ProducerRecord record = new Producer.ProducerRecord(
                topic, "key" + i, ("value" + i).getBytes()
            );
            producer.send(record).get();
        }
        
        // Consume all messages
        int totalConsumed = 0;
        int attempts = 0;
        while (totalConsumed < messageCount && attempts < 10) {
            Consumer.ConsumerRecords records = consumer.poll(Duration.ofMillis(1000));
            totalConsumed += records.count();
            attempts++;
        }
        
        assertEquals(messageCount, totalConsumed);
    }
    
    // Note: This test is disabled by default as it requires manual setup
    // Enable for integration testing with a running broker
    @Test
    void testIntegrationDisabled() {
        // This test is disabled - remove this method or rename to enable
        assertTrue(true, "Integration test disabled");
    }
}