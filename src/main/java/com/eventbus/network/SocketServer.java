package com.eventbus.network;

import com.eventbus.broker.RequestHandler;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import io.netty.handler.codec.LengthFieldPrepender;
import io.netty.handler.logging.LogLevel;
import io.netty.handler.logging.LoggingHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;

public class SocketServer implements Closeable {
    private static final Logger logger = LoggerFactory.getLogger(SocketServer.class);
    
    private final String host;
    private final int port;
    private final RequestHandler requestHandler;
    private EventLoopGroup bossGroup;
    private EventLoopGroup workerGroup;
    private Channel serverChannel;
    
    public SocketServer(String host, int port, RequestHandler requestHandler) {
        this.host = host;
        this.port = port;
        this.requestHandler = requestHandler;
    }
    
    public void start() throws InterruptedException {
        bossGroup = new NioEventLoopGroup(1);
        workerGroup = new NioEventLoopGroup();
        
        try {
            ServerBootstrap bootstrap = new ServerBootstrap();
            bootstrap.group(bossGroup, workerGroup)
                    .channel(NioServerSocketChannel.class)
                    .option(ChannelOption.SO_BACKLOG, 128)
                    .option(ChannelOption.SO_REUSEADDR, true)
                    .childOption(ChannelOption.SO_KEEPALIVE, true)
                    .childOption(ChannelOption.TCP_NODELAY, true)
                    .handler(new LoggingHandler(LogLevel.INFO))
                    .childHandler(new ChannelInitializer<SocketChannel>() {
                        @Override
                        public void initChannel(SocketChannel ch) {
                            ChannelPipeline pipeline = ch.pipeline();
                            
                            // Frame decoder - handles variable-length messages
                            pipeline.addLast("frameDecoder", 
                                new LengthFieldBasedFrameDecoder(1024 * 1024, 0, 4, 0, 4));
                            pipeline.addLast("frameEncoder", 
                                new LengthFieldPrepender(4));
                            
                            // Protocol handlers
                            pipeline.addLast("protocolHandler", 
                                new ProtocolHandler());
                            pipeline.addLast("requestProcessor", 
                                new RequestProcessor(requestHandler));
                        }
                    });
            
            ChannelFuture future = bootstrap.bind(host, port).sync();
            serverChannel = future.channel();
            
            logger.info("Event Bus server started on {}:{}", host, port);
            
        } catch (Exception e) {
            logger.error("Failed to start server", e);
            shutdown();
            throw e;
        }
    }
    
    public void awaitTermination() throws InterruptedException {
        if (serverChannel != null) {
            serverChannel.closeFuture().sync();
        }
    }
    
    public void shutdown() {
        logger.info("Shutting down Event Bus server...");
        
        if (serverChannel != null) {
            serverChannel.close();
        }
        
        if (workerGroup != null) {
            workerGroup.shutdownGracefully();
        }
        
        if (bossGroup != null) {
            bossGroup.shutdownGracefully();
        }
        
        logger.info("Event Bus server shutdown complete");
    }
    
    @Override
    public void close() throws IOException {
        shutdown();
    }
}