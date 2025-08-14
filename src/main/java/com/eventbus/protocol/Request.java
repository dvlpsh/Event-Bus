package com.eventbus.protocol;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;

@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes({
    @JsonSubTypes.Type(value = ProduceRequest.class, name = "PRODUCE"),
    @JsonSubTypes.Type(value = FetchRequest.class, name = "FETCH"),
    @JsonSubTypes.Type(value = MetadataRequest.class, name = "METADATA")
})
public abstract class Request {
    private final String correlationId;
    private final String clientId;
    
    public Request(String correlationId, String clientId) {
        this.correlationId = correlationId;
        this.clientId = clientId;
    }
    
    public String getCorrelationId() {
        return correlationId;
    }
    
    public String getClientId() {
        return clientId;
    }
    
    public abstract RequestType getType();
    
    public enum RequestType {
        PRODUCE, FETCH, METADATA
    }
}