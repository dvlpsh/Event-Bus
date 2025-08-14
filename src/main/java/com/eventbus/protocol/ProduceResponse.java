package com.eventbus.protocol;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

public class ProduceResponse extends Response {
    private final String topic;
    private final int partition;
    private final long offset;
    
    @JsonCreator
    public ProduceResponse(@JsonProperty("correlationId") String correlationId, 
                          @JsonProperty("topic") String topic, 
                          @JsonProperty("partition") int partition, 
                          @JsonProperty("offset") long offset) {
        super(correlationId);
        this.topic = topic;
        this.partition = partition;
        this.offset = offset;
    }
    
    public String getTopic() { return topic; }
    public int getPartition() { return partition; }
    public long getOffset() { return offset; }
}