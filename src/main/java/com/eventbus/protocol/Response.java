package com.eventbus.protocol;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;

@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes({
    @JsonSubTypes.Type(value = ProduceResponse.class, name = "PRODUCE"),
    @JsonSubTypes.Type(value = FetchResponse.class, name = "FETCH"),
    @JsonSubTypes.Type(value = MetadataResponse.class, name = "METADATA"),
    @JsonSubTypes.Type(value = ErrorResponse.class, name = "ERROR")
})
public abstract class Response {
    private final String correlationId;
    
    public Response(String correlationId) {
        this.correlationId = correlationId;
    }
    
    public String getCorrelationId() {
        return correlationId;
    }
}