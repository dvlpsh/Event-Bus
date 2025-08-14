package com.eventbus.monitoring;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

public class MetricsCollector {
    private static final Logger logger = LoggerFactory.getLogger(MetricsCollector.class);
    
    private static final MetricsCollector INSTANCE = new MetricsCollector();
    
    // Message metrics
    private final LongAdder messagesProduced = new LongAdder();
    private final LongAdder messagesConsumed = new LongAdder();
    private final LongAdder bytesProduced = new LongAdder();
    private final LongAdder bytesConsumed = new LongAdder();
    
    // Connection metrics
    private final AtomicLong activeConnections = new AtomicLong(0);
    private final LongAdder totalConnections = new LongAdder();
    
    // Request metrics
    private final ConcurrentHashMap<String, RequestMetrics> requestMetrics = new ConcurrentHashMap<>();
    
    // Topic metrics
    private final ConcurrentHashMap<String, TopicMetrics> topicMetrics = new ConcurrentHashMap<>();
    
    // Partition metrics
    private final ConcurrentHashMap<String, PartitionMetrics> partitionMetrics = new ConcurrentHashMap<>();
    
    private MetricsCollector() {
        logger.info("MetricsCollector initialized");
    }
    
    public static MetricsCollector getInstance() {
        return INSTANCE;
    }
    
    // Message metrics
    public void recordMessageProduced(String topic, int partition, int bytes) {
        messagesProduced.increment();
        bytesProduced.add(bytes);
        
        getTopicMetrics(topic).recordProduced(bytes);
        getPartitionMetrics(topic, partition).recordProduced(bytes);
    }
    
    public void recordMessageConsumed(String topic, int partition, int bytes) {
        messagesConsumed.increment();
        bytesConsumed.add(bytes);
        
        getTopicMetrics(topic).recordConsumed(bytes);
        getPartitionMetrics(topic, partition).recordConsumed(bytes);
    }
    
    // Connection metrics
    public void recordConnectionOpened() {
        activeConnections.incrementAndGet();
        totalConnections.increment();
    }
    
    public void recordConnectionClosed() {
        activeConnections.decrementAndGet();
    }
    
    // Request metrics
    public void recordRequest(String requestType, long duration, boolean success) {
        RequestMetrics metrics = requestMetrics.computeIfAbsent(requestType, k -> new RequestMetrics());
        metrics.record(duration, success);
    }
    
    // Getters for metrics
    public long getMessagesProduced() {
        return messagesProduced.sum();
    }
    
    public long getMessagesConsumed() {
        return messagesConsumed.sum();
    }
    
    public long getBytesProduced() {
        return bytesProduced.sum();
    }
    
    public long getBytesConsumed() {
        return bytesConsumed.sum();
    }
    
    public long getActiveConnections() {
        return activeConnections.get();
    }
    
    public long getTotalConnections() {
        return totalConnections.sum();
    }
    
    public RequestMetrics getRequestMetrics(String requestType) {
        return requestMetrics.get(requestType);
    }
    
    public TopicMetrics getTopicMetrics(String topic) {
        return topicMetrics.computeIfAbsent(topic, k -> new TopicMetrics(topic));
    }
    
    public PartitionMetrics getPartitionMetrics(String topic, int partition) {
        String key = topic + ":" + partition;
        return partitionMetrics.computeIfAbsent(key, k -> new PartitionMetrics(topic, partition));
    }
    
    public Metrics getAllMetrics() {
        Metrics metrics = new Metrics();
        
        metrics.messagesProduced = getMessagesProduced();
        metrics.messagesConsumed = getMessagesConsumed();
        metrics.bytesProduced = getBytesProduced();
        metrics.bytesConsumed = getBytesConsumed();
        metrics.activeConnections = getActiveConnections();
        metrics.totalConnections = getTotalConnections();
        
        metrics.requestMetrics = new ConcurrentHashMap<>(requestMetrics);
        metrics.topicMetrics = new ConcurrentHashMap<>(topicMetrics);
        metrics.partitionMetrics = new ConcurrentHashMap<>(partitionMetrics);
        
        return metrics;
    }
    
    public void reset() {
        messagesProduced.reset();
        messagesConsumed.reset();
        bytesProduced.reset();
        bytesConsumed.reset();
        activeConnections.set(0);
        totalConnections.reset();
        
        requestMetrics.clear();
        topicMetrics.clear();
        partitionMetrics.clear();
        
        logger.info("Metrics reset");
    }
    
    public static class RequestMetrics {
        private final LongAdder requestCount = new LongAdder();
        private final LongAdder successCount = new LongAdder();
        private final LongAdder totalDuration = new LongAdder();
        private final AtomicLong maxDuration = new AtomicLong(0);
        private final AtomicLong minDuration = new AtomicLong(Long.MAX_VALUE);
        
        public void record(long duration, boolean success) {
            requestCount.increment();
            if (success) {
                successCount.increment();
            }
            
            totalDuration.add(duration);
            
            // Update max duration
            long currentMax = maxDuration.get();
            while (duration > currentMax && !maxDuration.compareAndSet(currentMax, duration)) {
                currentMax = maxDuration.get();
            }
            
            // Update min duration
            long currentMin = minDuration.get();
            while (duration < currentMin && !minDuration.compareAndSet(currentMin, duration)) {
                currentMin = minDuration.get();
            }
        }
        
        public long getRequestCount() { return requestCount.sum(); }
        public long getSuccessCount() { return successCount.sum(); }
        public long getFailureCount() { return requestCount.sum() - successCount.sum(); }
        public double getSuccessRate() { 
            long total = requestCount.sum();
            return total > 0 ? (double) successCount.sum() / total : 0.0;
        }
        public double getAverageLatency() { 
            long count = requestCount.sum();
            return count > 0 ? (double) totalDuration.sum() / count : 0.0;
        }
        public long getMaxLatency() { 
            long max = maxDuration.get();
            return max == 0 ? 0 : max;
        }
        public long getMinLatency() { 
            long min = minDuration.get();
            return min == Long.MAX_VALUE ? 0 : min;
        }
    }
    
    public static class TopicMetrics {
        private final String topic;
        private final LongAdder messagesProduced = new LongAdder();
        private final LongAdder messagesConsumed = new LongAdder();
        private final LongAdder bytesProduced = new LongAdder();
        private final LongAdder bytesConsumed = new LongAdder();
        
        public TopicMetrics(String topic) {
            this.topic = topic;
        }
        
        public void recordProduced(int bytes) {
            messagesProduced.increment();
            bytesProduced.add(bytes);
        }
        
        public void recordConsumed(int bytes) {
            messagesConsumed.increment();
            bytesConsumed.add(bytes);
        }
        
        public String getTopic() { return topic; }
        public long getMessagesProduced() { return messagesProduced.sum(); }
        public long getMessagesConsumed() { return messagesConsumed.sum(); }
        public long getBytesProduced() { return bytesProduced.sum(); }
        public long getBytesConsumed() { return bytesConsumed.sum(); }
    }
    
    public static class PartitionMetrics {
        private final String topic;
        private final int partition;
        private final LongAdder messagesProduced = new LongAdder();
        private final LongAdder messagesConsumed = new LongAdder();
        private final LongAdder bytesProduced = new LongAdder();
        private final LongAdder bytesConsumed = new LongAdder();
        
        public PartitionMetrics(String topic, int partition) {
            this.topic = topic;
            this.partition = partition;
        }
        
        public void recordProduced(int bytes) {
            messagesProduced.increment();
            bytesProduced.add(bytes);
        }
        
        public void recordConsumed(int bytes) {
            messagesConsumed.increment();
            bytesConsumed.add(bytes);
        }
        
        public String getTopic() { return topic; }
        public int getPartition() { return partition; }
        public long getMessagesProduced() { return messagesProduced.sum(); }
        public long getMessagesConsumed() { return messagesConsumed.sum(); }
        public long getBytesProduced() { return bytesProduced.sum(); }
        public long getBytesConsumed() { return bytesConsumed.sum(); }
    }
    
    public static class Metrics {
        public long messagesProduced;
        public long messagesConsumed;
        public long bytesProduced;
        public long bytesConsumed;
        public long activeConnections;
        public long totalConnections;
        public ConcurrentHashMap<String, RequestMetrics> requestMetrics;
        public ConcurrentHashMap<String, TopicMetrics> topicMetrics;
        public ConcurrentHashMap<String, PartitionMetrics> partitionMetrics;
    }
}