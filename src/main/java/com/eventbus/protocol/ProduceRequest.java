package com.eventbus.protocol;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;

public class ProduceRequest extends Request {
    private final String topic;
    private final int partition;
    private final String key;
    private final byte[] value;
    
    @JsonCreator
    public ProduceRequest(@JsonProperty("correlationId") String correlationId, 
                         @JsonProperty("clientId") String clientId, 
                         @JsonProperty("topic") String topic, 
                         @JsonProperty("partition") int partition, 
                         @JsonProperty("key") String key, 
                         @JsonProperty("value") byte[] value) {
        super(correlationId, clientId);
        this.topic = topic;
        this.partition = partition;
        this.key = key;
        this.value = value;
    }
    
    @Override
    @JsonIgnore
    public RequestType getType() {
        return RequestType.PRODUCE;
    }
    
    public String getTopic() { return topic; }
    public int getPartition() { return partition; }
    public String getKey() { return key; }
    public byte[] getValue() { return value; }
}