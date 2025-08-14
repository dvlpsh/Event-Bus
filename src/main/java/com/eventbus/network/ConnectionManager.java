package com.eventbus.network;

import com.eventbus.protocol.*;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import io.netty.handler.codec.LengthFieldPrepender;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Future;

public class ConnectionManager implements Closeable {
    private static final Logger logger = LoggerFactory.getLogger(ConnectionManager.class);
    
    private final String brokerHost;
    private final int brokerPort;
    private final ObjectMapper objectMapper;
    private final ConcurrentHashMap<String, CompletableFuture<Response>> pendingRequests;
    
    private EventLoopGroup workerGroup;
    private Channel channel;
    private volatile boolean connected = false;
    
    public ConnectionManager(Properties config) {
        this.brokerHost = config.getProperty("bootstrap.servers", "localhost:9092").split(":")[0];
        this.brokerPort = Integer.parseInt(config.getProperty("bootstrap.servers", "localhost:9092").split(":")[1]);
        this.objectMapper = new ObjectMapper();
        this.pendingRequests = new ConcurrentHashMap<>();
        
        connect();
    }
    
    private void connect() {
        try {
            workerGroup = new NioEventLoopGroup();
            Bootstrap bootstrap = new Bootstrap();
            
            bootstrap.group(workerGroup)
                    .channel(NioSocketChannel.class)
                    .option(ChannelOption.SO_KEEPALIVE, true)
                    .option(ChannelOption.TCP_NODELAY, true)
                    .handler(new ChannelInitializer<SocketChannel>() {
                        @Override
                        public void initChannel(SocketChannel ch) {
                            ChannelPipeline pipeline = ch.pipeline();
                            
                            // Frame decoder/encoder
                            pipeline.addLast("frameDecoder", 
                                new LengthFieldBasedFrameDecoder(1024 * 1024, 0, 4, 0, 4));
                            pipeline.addLast("frameEncoder", 
                                new LengthFieldPrepender(4));
                                
                            // Response handler
                            pipeline.addLast("responseHandler", new ResponseHandler());
                        }
                    });
            
            ChannelFuture future = bootstrap.connect(brokerHost, brokerPort).sync();
            channel = future.channel();
            connected = true;
            
            logger.info("Connected to Event Bus broker at {}:{}", brokerHost, brokerPort);
            
        } catch (Exception e) {
            logger.error("Failed to connect to broker at {}:{}", brokerHost, brokerPort, e);
            throw new RuntimeException("Failed to connect to broker", e);
        }
    }
    
    public Future<Response> sendRequest(Request request) {
        if (!connected || channel == null || !channel.isActive()) {
            CompletableFuture<Response> future = new CompletableFuture<>();
            future.completeExceptionally(new IOException("Not connected to broker"));
            return future;
        }
        
        CompletableFuture<Response> future = new CompletableFuture<>();
        pendingRequests.put(request.getCorrelationId(), future);
        
        try {
            String json = objectMapper.writeValueAsString(request);
            byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
            
            ByteBuf buffer = Unpooled.wrappedBuffer(bytes);
            channel.writeAndFlush(buffer);
            
            logger.debug("Sent {} request with correlation ID: {}", 
                        request.getType(), request.getCorrelationId());
            
        } catch (Exception e) {
            pendingRequests.remove(request.getCorrelationId());
            future.completeExceptionally(e);
            logger.error("Error sending request", e);
        }
        
        return future;
    }
    
    public void flush() {
        if (channel != null && channel.isActive()) {
            channel.flush();
        }
    }
    
    @Override
    public void close() throws IOException {
        logger.info("Closing connection manager...");
        
        connected = false;
        
        // Complete all pending requests with error
        for (CompletableFuture<Response> future : pendingRequests.values()) {
            future.completeExceptionally(new IOException("Connection closed"));
        }
        pendingRequests.clear();
        
        if (channel != null) {
            channel.close();
        }
        
        if (workerGroup != null) {
            workerGroup.shutdownGracefully();
        }
        
        logger.info("Connection manager closed");
    }
    
    private class ResponseHandler extends SimpleChannelInboundHandler<ByteBuf> {
        @Override
        protected void channelRead0(ChannelHandlerContext ctx, ByteBuf msg) throws Exception {
            try {
                byte[] bytes = new byte[msg.readableBytes()];
                msg.readBytes(bytes);
                String json = new String(bytes, StandardCharsets.UTF_8);
                
                Response response = objectMapper.readValue(json, Response.class);
                
                CompletableFuture<Response> future = pendingRequests.remove(response.getCorrelationId());
                if (future != null) {
                    future.complete(response);
                    logger.debug("Received response with correlation ID: {}", response.getCorrelationId());
                } else {
                    logger.warn("Received response with unknown correlation ID: {}", response.getCorrelationId());
                }
                
            } catch (Exception e) {
                logger.error("Error processing response", e);
            }
        }
        
        @Override
        public void channelInactive(ChannelHandlerContext ctx) {
            logger.warn("Connection to broker lost");
            connected = false;
        }
        
        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            logger.error("Connection error", cause);
            ctx.close();
        }
    }
}