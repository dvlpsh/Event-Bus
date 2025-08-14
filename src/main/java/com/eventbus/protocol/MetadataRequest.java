package com.eventbus.protocol;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;

public class MetadataRequest extends Request {
    private final String topic;
    
    @JsonCreator
    public MetadataRequest(@JsonProperty("correlationId") String correlationId, 
                          @JsonProperty("clientId") String clientId, 
                          @JsonProperty("topic") String topic) {
        super(correlationId, clientId);
        this.topic = topic;
    }
    
    @Override
    @JsonIgnore
    public RequestType getType() {
        return RequestType.METADATA;
    }
    
    public String getTopic() { return topic; }
}