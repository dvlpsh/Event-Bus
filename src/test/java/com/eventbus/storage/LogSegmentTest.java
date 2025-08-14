package com.eventbus.storage;

import com.eventbus.protocol.Message;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class LogSegmentTest {
    
    @TempDir
    Path tempDir;
    
    private LogSegment logSegment;
    private static final String TOPIC_PARTITION = "test-topic-0";
    private static final long BASE_OFFSET = 0;
    private static final long MAX_SEGMENT_SIZE = 1024 * 1024; // 1MB
    
    @BeforeEach
    void setUp() throws IOException {
        logSegment = new LogSegment(TOPIC_PARTITION, BASE_OFFSET, tempDir, MAX_SEGMENT_SIZE);
    }
    
    @Test
    void testAppendAndRead() throws IOException {
        Message message = new Message(0, System.currentTimeMillis(), "key1", "value1".getBytes(), 0);
        
        boolean appended = logSegment.append(message);
        assertTrue(appended);
        
        List<Message> messages = logSegment.read(0, 10);
        assertEquals(1, messages.size());
        assertEquals(message, messages.get(0));
    }
    
    @Test
    void testMultipleMessages() throws IOException {
        for (int i = 0; i < 10; i++) {
            Message message = new Message(i, System.currentTimeMillis(), "key" + i, ("value" + i).getBytes(), 0);
            assertTrue(logSegment.append(message));
        }
        
        List<Message> messages = logSegment.read(0, 10);
        assertEquals(10, messages.size());
        
        for (int i = 0; i < 10; i++) {
            assertEquals(i, messages.get(i).getOffset());
            assertEquals("key" + i, messages.get(i).getKey());
            assertArrayEquals(("value" + i).getBytes(), messages.get(i).getValue());
        }
    }
    
    @Test
    void testReadFromOffset() throws IOException {
        for (int i = 0; i < 10; i++) {
            Message message = new Message(i, System.currentTimeMillis(), "key" + i, ("value" + i).getBytes(), 0);
            logSegment.append(message);
        }
        
        List<Message> messages = logSegment.read(5, 5);
        assertEquals(5, messages.size());
        assertEquals(5, messages.get(0).getOffset());
        assertEquals(9, messages.get(4).getOffset());
    }
    
    @Test
    void testNextOffset() throws IOException {
        assertEquals(0, logSegment.getNextOffset());
        
        Message message = new Message(0, System.currentTimeMillis(), "key1", "value1".getBytes(), 0);
        logSegment.append(message);
        
        assertEquals(1, logSegment.getNextOffset());
    }
    
    @Test
    void testSize() throws IOException {
        long initialSize = logSegment.size();
        
        Message message = new Message(0, System.currentTimeMillis(), "key1", "value1".getBytes(), 0);
        logSegment.append(message);
        
        assertTrue(logSegment.size() > initialSize);
    }
}