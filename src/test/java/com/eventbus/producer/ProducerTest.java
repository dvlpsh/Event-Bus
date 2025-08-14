package com.eventbus.producer;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Properties;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.*;

class ProducerTest {
    
    private Producer producer;
    
    @BeforeEach
    void setUp() {
        Properties config = new Properties();
        config.setProperty("client.id", "test-producer");
        config.setProperty("bootstrap.servers", "localhost:9092");
        
        // Note: These tests would require a running broker
        // For now, they're structure tests
        // producer = new Producer(config);
    }
    
    @Test
    void testProducerRecordCreation() {
        String topic = "test-topic";
        String key = "test-key";
        byte[] value = "test-value".getBytes();
        
        Producer.ProducerRecord record = new Producer.ProducerRecord(topic, key, value);
        
        assertEquals(topic, record.getTopic());
        assertEquals(key, record.getKey());
        assertArrayEquals(value, record.getValue());
        assertNull(record.getPartition());
    }
    
    @Test
    void testProducerRecordWithPartition() {
        String topic = "test-topic";
        String key = "test-key";
        byte[] value = "test-value".getBytes();
        Integer partition = 1;
        
        Producer.ProducerRecord record = new Producer.ProducerRecord(topic, partition, key, value);
        
        assertEquals(topic, record.getTopic());
        assertEquals(key, record.getKey());
        assertArrayEquals(value, record.getValue());
        assertEquals(partition, record.getPartition());
    }
    
    @Test
    void testProduceResult() {
        String topic = "test-topic";
        int partition = 0;
        long offset = 123;
        
        Producer.ProduceResult result = new Producer.ProduceResult(topic, partition, offset);
        
        assertEquals(topic, result.getTopic());
        assertEquals(partition, result.getPartition());
        assertEquals(offset, result.getOffset());
    }
    
    // Integration test - would require running broker
    // @Test
    // void testSendMessage() throws Exception {
    //     Producer.ProducerRecord record = new Producer.ProducerRecord("test-topic", "key1", "value1".getBytes());
    //     Future<Producer.ProduceResult> future = producer.send(record);
    //     Producer.ProduceResult result = future.get();
    //     assertNotNull(result);
    // }
}