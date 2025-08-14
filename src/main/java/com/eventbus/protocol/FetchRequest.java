package com.eventbus.protocol;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;

public class FetchRequest extends Request {
    private final String topic;
    private final int partition;
    private final long offset;
    private final int maxBytes;
    
    @JsonCreator
    public FetchRequest(@JsonProperty("correlationId") String correlationId, 
                       @JsonProperty("clientId") String clientId, 
                       @JsonProperty("topic") String topic, 
                       @JsonProperty("partition") int partition, 
                       @JsonProperty("offset") long offset, 
                       @JsonProperty("maxBytes") int maxBytes) {
        super(correlationId, clientId);
        this.topic = topic;
        this.partition = partition;
        this.offset = offset;
        this.maxBytes = maxBytes;
    }
    
    @Override
    @JsonIgnore
    public RequestType getType() {
        return RequestType.FETCH;
    }
    
    public String getTopic() { return topic; }
    public int getPartition() { return partition; }
    public long getOffset() { return offset; }
    public int getMaxBytes() { return maxBytes; }
}