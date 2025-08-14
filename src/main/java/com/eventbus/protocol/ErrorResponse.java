package com.eventbus.protocol;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

public class ErrorResponse extends Response {
    private final String error;
    private final String message;
    
    @JsonCreator
    public ErrorResponse(@JsonProperty("correlationId") String correlationId, 
                        @JsonProperty("error") String error, 
                        @JsonProperty("message") String message) {
        super(correlationId);
        this.error = error;
        this.message = message;
    }
    
    public String getError() { return error; }
    public String getMessage() { return message; }
}