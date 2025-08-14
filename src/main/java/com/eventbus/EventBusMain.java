package com.eventbus;

import com.eventbus.broker.BrokerServer;
import org.apache.commons.cli.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

public class EventBusMain {
    private static final Logger logger = LoggerFactory.getLogger(EventBusMain.class);
    
    public static void main(String[] args) {
        Options options = createOptions();
        CommandLineParser parser = new DefaultParser();
        
        try {
            CommandLine cmd = parser.parse(options, args);
            
            if (cmd.hasOption("h")) {
                printHelp(options);
                return;
            }
            
            String configFile = cmd.getOptionValue("config", "application.properties");
            Properties config = loadConfiguration(configFile);
            
            logger.info("Starting Event Bus server...");
            logger.info("Configuration loaded from: {}", configFile);
            
            // Initialize and start the broker server
            BrokerServer brokerServer = new BrokerServer(config);
            
            // Setup shutdown hook
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                logger.info("Shutting down Event Bus server...");
                try {
                    brokerServer.close();
                } catch (Exception e) {
                    logger.error("Error during shutdown", e);
                }
            }));
            
            // Start the broker
            brokerServer.start();
            logger.info("Event Bus server started successfully");
            
            // Wait for termination
            brokerServer.awaitTermination();
            
        } catch (ParseException e) {
            System.err.println("Error parsing command line arguments: " + e.getMessage());
            printHelp(options);
        } catch (Exception e) {
            logger.error("Error starting Event Bus server", e);
            System.exit(1);
        }
    }
    
    private static Options createOptions() {
        Options options = new Options();
        
        options.addOption(Option.builder("c")
                .longOpt("config")
                .hasArg()
                .argName("FILE")
                .desc("Configuration file path")
                .build());
                
        options.addOption(Option.builder("h")
                .longOpt("help")
                .desc("Show help message")
                .build());
                
        return options;
    }
    
    private static void printHelp(Options options) {
        HelpFormatter formatter = new HelpFormatter();
        formatter.printHelp("event-bus", "Event Bus - A distributed event streaming platform", 
                           options, null, true);
    }
    
    private static Properties loadConfiguration(String configFile) throws IOException {
        Properties properties = new Properties();
        
        try (InputStream input = EventBusMain.class.getClassLoader().getResourceAsStream(configFile)) {
            if (input == null) {
                throw new IOException("Configuration file not found: " + configFile);
            }
            properties.load(input);
        }
        
        return properties;
    }
}