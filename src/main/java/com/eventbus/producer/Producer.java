package com.eventbus.producer;

import com.eventbus.network.ConnectionManager;
import com.eventbus.protocol.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;

public class Producer implements Closeable {
    private static final Logger logger = LoggerFactory.getLogger(Producer.class);
    
    private final String clientId;
    private final ConnectionManager connectionManager;
    private final Partitioner partitioner;
    private final AtomicLong correlationIdGenerator;
    
    public Producer(Properties config) {
        this.clientId = config.getProperty("client.id", "producer-" + System.currentTimeMillis());
        this.connectionManager = new ConnectionManager(config);
        this.partitioner = new RoundRobinPartitioner();
        this.correlationIdGenerator = new AtomicLong(0);
        
        logger.info("Producer initialized with client ID: {}", clientId);
    }
    
    public Future<ProduceResult> send(ProducerRecord record) {
        return send(record, null);
    }
    
    public Future<ProduceResult> send(ProducerRecord record, Callback callback) {
        CompletableFuture<ProduceResult> future = new CompletableFuture<>();
        
        try {
            // Determine partition
            int partition = record.getPartition() != null ? 
                record.getPartition() : 
                partitioner.partition(record.getTopic(), record.getKey(), record.getValue());
            
            // Create request
            String correlationId = String.valueOf(correlationIdGenerator.incrementAndGet());
            ProduceRequest request = new ProduceRequest(
                correlationId,
                clientId,
                record.getTopic(),
                partition,
                record.getKey(),
                record.getValue()
            );
            
            logger.debug("Sending message to topic={}, partition={}, key={}", 
                        record.getTopic(), partition, record.getKey());
            
            // Send request asynchronously
            ((CompletableFuture<Response>) connectionManager.sendRequest(request))
                .thenAccept(response -> {
                    if (response instanceof ProduceResponse) {
                        ProduceResponse produceResponse = (ProduceResponse) response;
                        ProduceResult result = new ProduceResult(
                            produceResponse.getTopic(),
                            produceResponse.getPartition(),
                            produceResponse.getOffset()
                        );
                        
                        future.complete(result);
                        
                        if (callback != null) {
                            callback.onCompletion(result, null);
                        }
                        
                        logger.debug("Message sent successfully: topic={}, partition={}, offset={}", 
                                    result.getTopic(), result.getPartition(), result.getOffset());
                        
                    } else if (response instanceof ErrorResponse) {
                        ErrorResponse errorResponse = (ErrorResponse) response;
                        Exception error = new RuntimeException(errorResponse.getMessage());
                        
                        future.completeExceptionally(error);
                        
                        if (callback != null) {
                            callback.onCompletion(null, error);
                        }
                        
                        logger.error("Error sending message: {}", errorResponse.getMessage());
                    }
                })
                .exceptionally(throwable -> {
                    future.completeExceptionally(throwable);
                    
                    if (callback != null) {
                        callback.onCompletion(null, (Exception) throwable);
                    }
                    
                    logger.error("Error sending message", throwable);
                    return null;
                });
                
        } catch (Exception e) {
            future.completeExceptionally(e);
            
            if (callback != null) {
                callback.onCompletion(null, e);
            }
            
            logger.error("Error preparing message for send", e);
        }
        
        return future;
    }
    
    public void flush() {
        // TODO: Implement batching and flush logic
        logger.debug("Flush called - waiting for pending sends to complete");
        connectionManager.flush();
    }
    
    @Override
    public void close() throws IOException {
        logger.info("Closing producer...");
        
        try {
            flush();
            connectionManager.close();
        } catch (Exception e) {
            logger.error("Error closing producer", e);
            throw new IOException("Error closing producer", e);
        }
        
        logger.info("Producer closed");
    }
    
    public static class ProducerRecord {
        private final String topic;
        private final String key;
        private final byte[] value;
        private final Integer partition;
        
        public ProducerRecord(String topic, String key, byte[] value) {
            this(topic, null, key, value);
        }
        
        public ProducerRecord(String topic, Integer partition, String key, byte[] value) {
            this.topic = topic;
            this.partition = partition;
            this.key = key;
            this.value = value;
        }
        
        public String getTopic() { return topic; }
        public String getKey() { return key; }
        public byte[] getValue() { return value; }
        public Integer getPartition() { return partition; }
    }
    
    public static class ProduceResult {
        private final String topic;
        private final int partition;
        private final long offset;
        
        public ProduceResult(String topic, int partition, long offset) {
            this.topic = topic;
            this.partition = partition;
            this.offset = offset;
        }
        
        public String getTopic() { return topic; }
        public int getPartition() { return partition; }
        public long getOffset() { return offset; }
        
        @Override
        public String toString() {
            return "ProduceResult{" +
                    "topic='" + topic + '\'' +
                    ", partition=" + partition +
                    ", offset=" + offset +
                    '}';
        }
    }
    
    @FunctionalInterface
    public interface Callback {
        void onCompletion(ProduceResult result, Exception exception);
    }
}