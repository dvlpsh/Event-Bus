package com.eventbus.network;

import com.eventbus.broker.RequestHandler;
import com.eventbus.protocol.Request;
import com.eventbus.protocol.Response;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class RequestProcessor extends SimpleChannelInboundHandler<Request> {
    private static final Logger logger = LoggerFactory.getLogger(RequestProcessor.class);
    
    private final RequestHandler requestHandler;
    
    public RequestProcessor(RequestHandler requestHandler) {
        this.requestHandler = requestHandler;
    }
    
    @Override
    protected void channelRead0(ChannelHandlerContext ctx, Request request) throws Exception {
        try {
            logger.debug("Processing {} request from {}", 
                        request.getType(), ctx.channel().remoteAddress());
            
            Response response = requestHandler.handleRequest(request);
            ctx.writeAndFlush(response);
            
        } catch (Exception e) {
            logger.error("Error processing request from {}", ctx.channel().remoteAddress(), e);
            
            // Send error response
            Response errorResponse = new com.eventbus.protocol.ErrorResponse(
                request.getCorrelationId(), 
                "INTERNAL_ERROR", 
                e.getMessage()
            );
            ctx.writeAndFlush(errorResponse);
        }
    }
    
    @Override
    public void channelActive(ChannelHandlerContext ctx) {
        logger.info("Client connected: {}", ctx.channel().remoteAddress());
    }
    
    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        logger.info("Client disconnected: {}", ctx.channel().remoteAddress());
    }
    
    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        logger.error("Request processor error for {}", ctx.channel().remoteAddress(), cause);
        ctx.close();
    }
}