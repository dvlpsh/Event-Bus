package com.eventbus.storage;

import com.eventbus.protocol.Message;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class LogManagerTest {
    
    @TempDir
    Path tempDir;
    
    private LogManager logManager;
    private static final long SEGMENT_SIZE = 1024;
    private static final long RETENTION_MS = 3600000; // 1 hour
    
    @BeforeEach
    void setUp() throws IOException {
        logManager = new LogManager(tempDir.toString(), SEGMENT_SIZE, RETENTION_MS);
    }
    
    @Test
    void testAppendAndRead() throws IOException {
        String topic = "test-topic";
        int partition = 0;
        Message message = new Message(0, System.currentTimeMillis(), "key1", "value1".getBytes(), partition);
        
        logManager.append(topic, partition, message);
        
        List<Message> messages = logManager.read(topic, partition, 0, 10);
        assertEquals(1, messages.size());
        assertEquals(message, messages.get(0));
    }
    
    @Test
    void testMultipleTopicsPartitions() throws IOException {
        String topic1 = "topic1";
        String topic2 = "topic2";
        
        Message message1 = new Message(0, System.currentTimeMillis(), "key1", "value1".getBytes(), 0);
        Message message2 = new Message(0, System.currentTimeMillis(), "key2", "value2".getBytes(), 1);
        Message message3 = new Message(0, System.currentTimeMillis(), "key3", "value3".getBytes(), 0);
        
        logManager.append(topic1, 0, message1);
        logManager.append(topic1, 1, message2);
        logManager.append(topic2, 0, message3);
        
        List<Message> topic1Messages = logManager.read(topic1, 0, 0, 10);
        List<Message> topic1Partition1Messages = logManager.read(topic1, 1, 0, 10);
        List<Message> topic2Messages = logManager.read(topic2, 0, 0, 10);
        
        assertEquals(1, topic1Messages.size());
        assertEquals(1, topic1Partition1Messages.size());
        assertEquals(1, topic2Messages.size());
        
        assertEquals(message1, topic1Messages.get(0));
        assertEquals(message2, topic1Partition1Messages.get(0));
        assertEquals(message3, topic2Messages.get(0));
    }
    
    @Test
    void testHighWaterMark() throws IOException {
        String topic = "test-topic";
        int partition = 0;
        
        assertEquals(0, logManager.getHighWaterMark(topic, partition));
        
        for (int i = 0; i < 5; i++) {
            Message message = new Message(i, System.currentTimeMillis(), "key" + i, ("value" + i).getBytes(), partition);
            logManager.append(topic, partition, message);
        }
        
        assertEquals(5, logManager.getHighWaterMark(topic, partition));
    }
    
    @Test
    void testReadNonExistentTopic() throws IOException {
        List<Message> messages = logManager.read("non-existent", 0, 0, 10);
        assertTrue(messages.isEmpty());
    }
}