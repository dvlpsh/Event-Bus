package com.eventbus.network;

import com.eventbus.protocol.Request;
import com.eventbus.protocol.Response;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToMessageCodec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.List;

public class ProtocolHandler extends MessageToMessageCodec<ByteBuf, Response> {
    private static final Logger logger = LoggerFactory.getLogger(ProtocolHandler.class);
    private final ObjectMapper objectMapper = new ObjectMapper();
    
    @Override
    protected void encode(ChannelHandlerContext ctx, Response response, List<Object> out) throws Exception {
        try {
            String json = objectMapper.writeValueAsString(response);
            byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
            
            ByteBuf buffer = ctx.alloc().buffer(bytes.length);
            buffer.writeBytes(bytes);
            out.add(buffer);
            
            logger.debug("Encoded response: {}", response.getClass().getSimpleName());
        } catch (Exception e) {
            logger.error("Failed to encode response", e);
            throw e;
        }
    }
    
    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf msg, List<Object> out) throws Exception {
        try {
            byte[] bytes = new byte[msg.readableBytes()];
            msg.readBytes(bytes);
            String json = new String(bytes, StandardCharsets.UTF_8);
            
            Request request = objectMapper.readValue(json, Request.class);
            out.add(request);
            
            logger.debug("Decoded request: {}", request.getClass().getSimpleName());
        } catch (Exception e) {
            logger.error("Failed to decode request from: {}", ctx.channel().remoteAddress(), e);
            // Don't propagate decode errors - they'll close the connection
        }
    }
    
    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        logger.error("Protocol handler error for {}", ctx.channel().remoteAddress(), cause);
        ctx.close();
    }
}