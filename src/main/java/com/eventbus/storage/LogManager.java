package com.eventbus.storage;

import com.eventbus.protocol.Message;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentNavigableMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public class LogManager implements Closeable {
    private static final Logger logger = LoggerFactory.getLogger(LogManager.class);
    
    private final Path logDir;
    private final long segmentSize;
    private final long retentionMs;
    private final Map<String, TopicPartitionLog> topicPartitionLogs;
    private final ReadWriteLock lock = new ReentrantReadWriteLock();
    
    public LogManager(String logDirPath, long segmentSize, long retentionMs) throws IOException {
        this.logDir = Paths.get(logDirPath);
        this.segmentSize = segmentSize;
        this.retentionMs = retentionMs;
        this.topicPartitionLogs = new ConcurrentHashMap<>();
        
        Files.createDirectories(logDir);
        loadExistingLogs();
        
        logger.info("LogManager initialized with log directory: {}", logDir);
    }
    
    private void loadExistingLogs() throws IOException {
        // TODO: Implement log recovery from existing files
        logger.info("Loading existing logs from {}", logDir);
    }
    
    public void append(String topic, int partition, Message message) throws IOException {
        String topicPartition = getTopicPartitionKey(topic, partition);
        TopicPartitionLog log = getOrCreateLog(topicPartition);
        log.append(message);
    }
    
    public List<Message> read(String topic, int partition, long startOffset, int maxMessages) throws IOException {
        String topicPartition = getTopicPartitionKey(topic, partition);
        TopicPartitionLog log = topicPartitionLogs.get(topicPartition);
        
        if (log == null) {
            return new ArrayList<>();
        }
        
        return log.read(startOffset, maxMessages);
    }
    
    public long getHighWaterMark(String topic, int partition) {
        String topicPartition = getTopicPartitionKey(topic, partition);
        TopicPartitionLog log = topicPartitionLogs.get(topicPartition);
        
        if (log == null) {
            return 0;
        }
        
        return log.getHighWaterMark();
    }
    
    private TopicPartitionLog getOrCreateLog(String topicPartition) throws IOException {
        TopicPartitionLog log = topicPartitionLogs.get(topicPartition);
        if (log == null) {
            lock.writeLock().lock();
            try {
                log = topicPartitionLogs.get(topicPartition);
                if (log == null) {
                    log = new TopicPartitionLog(topicPartition, logDir, segmentSize);
                    topicPartitionLogs.put(topicPartition, log);
                }
            } finally {
                lock.writeLock().unlock();
            }
        }
        return log;
    }
    
    private String getTopicPartitionKey(String topic, int partition) {
        return topic + "-" + partition;
    }
    
    public void cleanupLogs() {
        logger.info("Starting log cleanup");
        long currentTime = System.currentTimeMillis();
        
        for (Map.Entry<String, TopicPartitionLog> entry : topicPartitionLogs.entrySet()) {
            try {
                entry.getValue().cleanup(currentTime - retentionMs);
            } catch (IOException e) {
                logger.error("Error cleaning up log for {}", entry.getKey(), e);
            }
        }
    }
    
    @Override
    public void close() throws IOException {
        lock.writeLock().lock();
        try {
            for (TopicPartitionLog log : topicPartitionLogs.values()) {
                log.close();
            }
            topicPartitionLogs.clear();
            logger.info("LogManager closed");
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    private static class TopicPartitionLog implements Closeable {
        private final String topicPartition;
        private final Path logDir;
        private final long segmentSize;
        private final ConcurrentNavigableMap<Long, LogSegment> segments;
        private volatile LogSegment activeSegment;
        private final ReadWriteLock lock = new ReentrantReadWriteLock();
        
        public TopicPartitionLog(String topicPartition, Path logDir, long segmentSize) throws IOException {
            this.topicPartition = topicPartition;
            this.logDir = logDir;
            this.segmentSize = segmentSize;
            this.segments = new ConcurrentSkipListMap<>();
            
            // Create initial segment
            createNewSegment(0);
        }
        
        private void createNewSegment(long baseOffset) throws IOException {
            LogSegment segment = new LogSegment(topicPartition, baseOffset, logDir, segmentSize);
            segments.put(baseOffset, segment);
            activeSegment = segment;
            
            logger.debug("Created new segment for {} with base offset {}", topicPartition, baseOffset);
        }
        
        public void append(Message message) throws IOException {
            lock.writeLock().lock();
            try {
                if (activeSegment.isFull()) {
                    long nextOffset = activeSegment.getNextOffset();
                    createNewSegment(nextOffset);
                }
                
                if (!activeSegment.append(message)) {
                    // Segment became full, create new one
                    long nextOffset = activeSegment.getNextOffset();
                    createNewSegment(nextOffset);
                    activeSegment.append(message);
                }
            } finally {
                lock.writeLock().unlock();
            }
        }
        
        public List<Message> read(long startOffset, int maxMessages) throws IOException {
            lock.readLock().lock();
            try {
                List<Message> messages = new ArrayList<>();
                
                // Find the segment containing the start offset
                Map.Entry<Long, LogSegment> entry = segments.floorEntry(startOffset);
                if (entry == null) {
                    return messages;
                }
                
                LogSegment segment = entry.getValue();
                long currentOffset = startOffset;
                int remainingMessages = maxMessages;
                
                while (segment != null && remainingMessages > 0) {
                    List<Message> segmentMessages = segment.read(currentOffset, remainingMessages);
                    messages.addAll(segmentMessages);
                    remainingMessages -= segmentMessages.size();
                    
                    if (!segmentMessages.isEmpty()) {
                        currentOffset = segmentMessages.get(segmentMessages.size() - 1).getOffset() + 1;
                    }
                    
                    // Move to next segment
                    entry = segments.higherEntry(segment.getBaseOffset());
                    segment = entry != null ? entry.getValue() : null;
                }
                
                return messages;
            } finally {
                lock.readLock().unlock();
            }
        }
        
        public long getHighWaterMark() {
            lock.readLock().lock();
            try {
                return activeSegment != null ? activeSegment.getNextOffset() : 0;
            } finally {
                lock.readLock().unlock();
            }
        }
        
        public void cleanup(long retentionTimestamp) throws IOException {
            lock.writeLock().lock();
            try {
                Iterator<Map.Entry<Long, LogSegment>> iterator = segments.entrySet().iterator();
                
                while (iterator.hasNext()) {
                    Map.Entry<Long, LogSegment> entry = iterator.next();
                    LogSegment segment = entry.getValue();
                    
                    // Don't delete the active segment
                    if (segment == activeSegment) {
                        break;
                    }
                    
                    // For simplicity, we'll delete segments older than retention time
                    // In a real implementation, you'd check the timestamp of the last message
                    if (System.currentTimeMillis() - retentionTimestamp > 0) {
                        segment.delete();
                        iterator.remove();
                        logger.info("Deleted segment {} due to retention policy", segment.getBaseOffset());
                    }
                }
            } finally {
                lock.writeLock().unlock();
            }
        }
        
        @Override
        public void close() throws IOException {
            lock.writeLock().lock();
            try {
                for (LogSegment segment : segments.values()) {
                    segment.close();
                }
                segments.clear();
                activeSegment = null;
            } finally {
                lock.writeLock().unlock();
            }
        }
    }
}