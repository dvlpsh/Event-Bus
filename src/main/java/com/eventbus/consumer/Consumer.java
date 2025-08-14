package com.eventbus.consumer;

import com.eventbus.network.ConnectionManager;
import com.eventbus.protocol.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

public class Consumer implements Closeable {
    private static final Logger logger = LoggerFactory.getLogger(Consumer.class);
    
    private final String clientId;
    private final String groupId;
    private final ConnectionManager connectionManager;
    private final OffsetManager offsetManager;
    private final AtomicLong correlationIdGenerator;
    private final Map<String, Set<Integer>> subscriptions;
    private final boolean autoCommit;
    
    public Consumer(Properties config) {
        this.clientId = config.getProperty("client.id", "consumer-" + System.currentTimeMillis());
        this.groupId = config.getProperty("group.id", "default-group");
        this.connectionManager = new ConnectionManager(config);
        this.offsetManager = new OffsetManager(groupId);
        this.correlationIdGenerator = new AtomicLong(0);
        this.subscriptions = new ConcurrentHashMap<>();
        this.autoCommit = Boolean.parseBoolean(config.getProperty("enable.auto.commit", "true"));
        
        logger.info("Consumer initialized with client ID: {} and group ID: {}", clientId, groupId);
    }
    
    public void subscribe(String topic) {
        subscribe(Collections.singletonList(topic));
    }
    
    public void subscribe(Collection<String> topics) {
        for (String topic : topics) {
            // For simplicity, assume single partition (0) for each topic
            subscriptions.put(topic, Collections.singleton(0));
            logger.info("Subscribed to topic: {}", topic);
        }
    }
    
    public ConsumerRecords poll(Duration timeout) {
        Map<String, List<ConsumerRecord>> recordsByTopic = new HashMap<>();
        
        for (Map.Entry<String, Set<Integer>> entry : subscriptions.entrySet()) {
            String topic = entry.getKey();
            Set<Integer> partitions = entry.getValue();
            
            for (Integer partition : partitions) {
                try {
                    List<ConsumerRecord> records = fetchRecords(topic, partition, 100);
                    if (!records.isEmpty()) {
                        recordsByTopic.computeIfAbsent(topic, k -> new ArrayList<>()).addAll(records);
                    }
                } catch (Exception e) {
                    logger.error("Error fetching records for topic={}, partition={}", topic, partition, e);
                }
            }
        }
        
        ConsumerRecords consumerRecords = new ConsumerRecords(recordsByTopic);
        
        // Auto-commit offsets if enabled
        if (autoCommit && !consumerRecords.isEmpty()) {
            commitAsync();
        }
        
        return consumerRecords;
    }
    
    private List<ConsumerRecord> fetchRecords(String topic, int partition, int maxRecords) throws Exception {
        long currentOffset = offsetManager.getOffset(topic, partition);
        
        String correlationId = String.valueOf(correlationIdGenerator.incrementAndGet());
        FetchRequest request = new FetchRequest(
            correlationId,
            clientId,
            topic,
            partition,
            currentOffset,
            maxRecords * 1024 // Rough estimate of bytes
        );
        
        CompletableFuture<Response> future = (CompletableFuture<Response>) connectionManager.sendRequest(request);
        Response response = future.get();
        
        if (response instanceof FetchResponse) {
            FetchResponse fetchResponse = (FetchResponse) response;
            List<ConsumerRecord> consumerRecords = new ArrayList<>();
            
            for (Message message : fetchResponse.getMessages()) {
                ConsumerRecord record = new ConsumerRecord(
                    message.getOffset(),
                    message.getTimestamp(),
                    topic,
                    partition,
                    message.getKey(),
                    message.getValue()
                );
                consumerRecords.add(record);
                
                // Update offset to next message
                offsetManager.updateOffset(topic, partition, message.getOffset() + 1);
            }
            
            logger.debug("Fetched {} records from topic={}, partition={}", 
                        consumerRecords.size(), topic, partition);
            
            return consumerRecords;
            
        } else if (response instanceof ErrorResponse) {
            ErrorResponse errorResponse = (ErrorResponse) response;
            throw new RuntimeException("Fetch error: " + errorResponse.getMessage());
        }
        
        return Collections.emptyList();
    }
    
    public void commitSync() {
        try {
            offsetManager.commitOffsets();
            logger.debug("Committed offsets synchronously");
        } catch (Exception e) {
            logger.error("Error committing offsets synchronously", e);
            throw new RuntimeException("Error committing offsets", e);
        }
    }
    
    public void commitAsync() {
        CompletableFuture.runAsync(() -> {
            try {
                offsetManager.commitOffsets();
                logger.debug("Committed offsets asynchronously");
            } catch (Exception e) {
                logger.error("Error committing offsets asynchronously", e);
            }
        });
    }
    
    public void seekToBeginning(String topic, int partition) {
        offsetManager.updateOffset(topic, partition, 0);
        logger.info("Seek to beginning for topic={}, partition={}", topic, partition);
    }
    
    public void seek(String topic, int partition, long offset) {
        offsetManager.updateOffset(topic, partition, offset);
        logger.info("Seek to offset {} for topic={}, partition={}", offset, topic, partition);
    }
    
    @Override
    public void close() throws IOException {
        logger.info("Closing consumer...");
        
        try {
            if (autoCommit) {
                commitSync();
            }
            connectionManager.close();
        } catch (Exception e) {
            logger.error("Error closing consumer", e);
            throw new IOException("Error closing consumer", e);
        }
        
        logger.info("Consumer closed");
    }
    
    public static class ConsumerRecords implements Iterable<ConsumerRecord> {
        private final Map<String, List<ConsumerRecord>> recordsByTopic;
        private final List<ConsumerRecord> allRecords;
        
        public ConsumerRecords(Map<String, List<ConsumerRecord>> recordsByTopic) {
            this.recordsByTopic = new HashMap<>(recordsByTopic);
            this.allRecords = new ArrayList<>();
            
            for (List<ConsumerRecord> records : recordsByTopic.values()) {
                allRecords.addAll(records);
            }
        }
        
        @Override
        public Iterator<ConsumerRecord> iterator() {
            return allRecords.iterator();
        }
        
        public List<ConsumerRecord> records(String topic) {
            return recordsByTopic.getOrDefault(topic, Collections.emptyList());
        }
        
        public int count() {
            return allRecords.size();
        }
        
        public boolean isEmpty() {
            return allRecords.isEmpty();
        }
    }
    
    public static class ConsumerRecord {
        private final long offset;
        private final long timestamp;
        private final String topic;
        private final int partition;
        private final String key;
        private final byte[] value;
        
        public ConsumerRecord(long offset, long timestamp, String topic, int partition, 
                            String key, byte[] value) {
            this.offset = offset;
            this.timestamp = timestamp;
            this.topic = topic;
            this.partition = partition;
            this.key = key;
            this.value = value;
        }
        
        public long getOffset() { return offset; }
        public long getTimestamp() { return timestamp; }
        public String getTopic() { return topic; }
        public int getPartition() { return partition; }
        public String getKey() { return key; }
        public byte[] getValue() { return value; }
        
        @Override
        public String toString() {
            return "ConsumerRecord{" +
                    "offset=" + offset +
                    ", timestamp=" + timestamp +
                    ", topic='" + topic + '\'' +
                    ", partition=" + partition +
                    ", key='" + key + '\'' +
                    ", valueSize=" + (value != null ? value.length : 0) +
                    '}';
        }
    }
}