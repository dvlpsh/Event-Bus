package com.eventbus.broker;

import com.eventbus.protocol.*;
import com.eventbus.storage.LogManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.List;

public class RequestHandler {
    private static final Logger logger = LoggerFactory.getLogger(RequestHandler.class);
    
    private final LogManager logManager;
    private final TopicManager topicManager;
    private final PartitionManager partitionManager;
    private final String brokerId;
    
    public RequestHandler(LogManager logManager, TopicManager topicManager, 
                         PartitionManager partitionManager, String brokerId) {
        this.logManager = logManager;
        this.topicManager = topicManager;
        this.partitionManager = partitionManager;
        this.brokerId = brokerId;
    }
    
    public Response handleRequest(Request request) throws IOException {
        switch (request.getType()) {
            case PRODUCE:
                return handleProduceRequest((ProduceRequest) request);
            case FETCH:
                return handleFetchRequest((FetchRequest) request);
            case METADATA:
                return handleMetadataRequest((MetadataRequest) request);
            default:
                return new ErrorResponse(request.getCorrelationId(), 
                                       "UNKNOWN_REQUEST_TYPE", 
                                       "Unknown request type: " + request.getType());
        }
    }
    
    private Response handleProduceRequest(ProduceRequest request) throws IOException {
        try {
            // Ensure topic exists
            topicManager.ensureTopicExists(request.getTopic());
            
            // Ensure partition assignment exists
            if (!partitionManager.isPartitionLeader(request.getTopic(), request.getPartition())) {
                // Auto-assign partition if not exists
                TopicManager.TopicMetadata metadata = topicManager.getTopicMetadata(request.getTopic());
                if (metadata != null) {
                    partitionManager.assignPartitionsForTopic(request.getTopic(), 
                        metadata.getPartitions(), java.util.Collections.singletonList(brokerId));
                }
            }
            
            long currentOffset = logManager.getHighWaterMark(request.getTopic(), request.getPartition());
            
            Message message = new Message(
                currentOffset,
                System.currentTimeMillis(),
                request.getKey(),
                request.getValue(),
                request.getPartition()
            );
            
            logManager.append(request.getTopic(), request.getPartition(), message);
            
            logger.debug("Produced message to topic={}, partition={}, offset={}", 
                        request.getTopic(), request.getPartition(), currentOffset);
            
            return new ProduceResponse(
                request.getCorrelationId(),
                request.getTopic(),
                request.getPartition(),
                currentOffset
            );
            
        } catch (Exception e) {
            logger.error("Error handling produce request", e);
            return new ErrorResponse(request.getCorrelationId(), 
                                   "PRODUCE_ERROR", 
                                   e.getMessage());
        }
    }
    
    private Response handleFetchRequest(FetchRequest request) throws IOException {
        try {
            int maxMessages = Math.min(request.getMaxBytes() / 100, 1000); // Rough estimate
            
            List<Message> messages = logManager.read(
                request.getTopic(),
                request.getPartition(),
                request.getOffset(),
                maxMessages
            );
            
            logger.debug("Fetched {} messages from topic={}, partition={}, offset={}", 
                        messages.size(), request.getTopic(), request.getPartition(), request.getOffset());
            
            return new FetchResponse(
                request.getCorrelationId(),
                request.getTopic(),
                request.getPartition(),
                messages
            );
            
        } catch (Exception e) {
            logger.error("Error handling fetch request", e);
            return new ErrorResponse(request.getCorrelationId(), 
                                   "FETCH_ERROR", 
                                   e.getMessage());
        }
    }
    
    private Response handleMetadataRequest(MetadataRequest request) {
        try {
            TopicManager.TopicMetadata metadata = topicManager.getTopicMetadata(request.getTopic());
            
            if (metadata == null) {
                // Topic doesn't exist, create it with defaults
                topicManager.createTopic(request.getTopic());
                metadata = topicManager.getTopicMetadata(request.getTopic());
            }
            
            return new MetadataResponse(
                request.getCorrelationId(),
                request.getTopic(),
                metadata != null ? metadata.getPartitions() : 1,
                brokerId
            );
            
        } catch (Exception e) {
            logger.error("Error handling metadata request", e);
            return new ErrorResponse(request.getCorrelationId(), 
                                   "METADATA_ERROR", 
                                   e.getMessage());
        }
    }
}