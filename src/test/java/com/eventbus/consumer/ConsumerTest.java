package com.eventbus.consumer;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.*;

class ConsumerTest {
    
    private Consumer consumer;
    
    @BeforeEach
    void setUp() {
        Properties config = new Properties();
        config.setProperty("client.id", "test-consumer");
        config.setProperty("group.id", "test-group");
        config.setProperty("bootstrap.servers", "localhost:9092");
        config.setProperty("enable.auto.commit", "false");
        
        // Note: These tests would require a running broker
        // For now, they're structure tests
        // consumer = new Consumer(config);
    }
    
    @Test
    void testConsumerRecordCreation() {
        long offset = 100;
        long timestamp = System.currentTimeMillis();
        String topic = "test-topic";
        int partition = 0;
        String key = "test-key";
        byte[] value = "test-value".getBytes();
        
        Consumer.ConsumerRecord record = new Consumer.ConsumerRecord(
            offset, timestamp, topic, partition, key, value
        );
        
        assertEquals(offset, record.getOffset());
        assertEquals(timestamp, record.getTimestamp());
        assertEquals(topic, record.getTopic());
        assertEquals(partition, record.getPartition());
        assertEquals(key, record.getKey());
        assertArrayEquals(value, record.getValue());
    }
    
    @Test
    void testConsumerRecords() {
        Consumer.ConsumerRecord record1 = new Consumer.ConsumerRecord(
            0, System.currentTimeMillis(), "topic1", 0, "key1", "value1".getBytes()
        );
        Consumer.ConsumerRecord record2 = new Consumer.ConsumerRecord(
            1, System.currentTimeMillis(), "topic1", 0, "key2", "value2".getBytes()
        );
        Consumer.ConsumerRecord record3 = new Consumer.ConsumerRecord(
            0, System.currentTimeMillis(), "topic2", 0, "key3", "value3".getBytes()
        );
        
        Consumer.ConsumerRecords records = new Consumer.ConsumerRecords(
            Collections.singletonMap("topic1", Arrays.asList(record1, record2))
        );
        
        assertEquals(2, records.count());
        assertFalse(records.isEmpty());
        
        List<Consumer.ConsumerRecord> topic1Records = records.records("topic1");
        assertEquals(2, topic1Records.size());
        
        List<Consumer.ConsumerRecord> topic2Records = records.records("topic2");
        assertTrue(topic2Records.isEmpty());
        
        int count = 0;
        for (Consumer.ConsumerRecord record : records) {
            count++;
        }
        assertEquals(2, count);
    }
    
    @Test
    void testEmptyConsumerRecords() {
        Consumer.ConsumerRecords records = new Consumer.ConsumerRecords(Collections.emptyMap());
        
        assertEquals(0, records.count());
        assertTrue(records.isEmpty());
        
        int count = 0;
        for (Consumer.ConsumerRecord record : records) {
            count++;
        }
        assertEquals(0, count);
    }
    
    // Integration tests - would require running broker
    // @Test
    // void testSubscribeAndPoll() {
    //     consumer.subscribe("test-topic");
    //     Consumer.ConsumerRecords records = consumer.poll(Duration.ofMillis(1000));
    //     assertNotNull(records);
    // }
}