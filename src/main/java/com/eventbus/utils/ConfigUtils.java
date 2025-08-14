package com.eventbus.utils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.util.Properties;

public class ConfigUtils {
    private static final Logger logger = LoggerFactory.getLogger(ConfigUtils.class);
    
    public static Properties loadProperties(String fileName) throws IOException {
        Properties properties = new Properties();
        
        try (InputStream input = ConfigUtils.class.getClassLoader().getResourceAsStream(fileName)) {
            if (input == null) {
                throw new FileNotFoundException("Configuration file not found: " + fileName);
            }
            properties.load(input);
        }
        
        return properties;
    }
    
    public static Properties loadPropertiesFromFile(String filePath) throws IOException {
        Properties properties = new Properties();
        
        try (FileInputStream input = new FileInputStream(filePath)) {
            properties.load(input);
        }
        
        return properties;
    }
    
    public static void saveProperties(Properties properties, String filePath, String comments) throws IOException {
        try (FileOutputStream output = new FileOutputStream(filePath)) {
            properties.store(output, comments);
        }
    }
    
    public static String getString(Properties properties, String key, String defaultValue) {
        return properties.getProperty(key, defaultValue);
    }
    
    public static int getInt(Properties properties, String key, int defaultValue) {
        String value = properties.getProperty(key);
        if (value == null) {
            return defaultValue;
        }
        
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException e) {
            logger.warn("Invalid integer value for key '{}': {}. Using default: {}", key, value, defaultValue);
            return defaultValue;
        }
    }
    
    public static long getLong(Properties properties, String key, long defaultValue) {
        String value = properties.getProperty(key);
        if (value == null) {
            return defaultValue;
        }
        
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException e) {
            logger.warn("Invalid long value for key '{}': {}. Using default: {}", key, value, defaultValue);
            return defaultValue;
        }
    }
    
    public static boolean getBoolean(Properties properties, String key, boolean defaultValue) {
        String value = properties.getProperty(key);
        if (value == null) {
            return defaultValue;
        }
        
        return Boolean.parseBoolean(value);
    }
    
    public static double getDouble(Properties properties, String key, double defaultValue) {
        String value = properties.getProperty(key);
        if (value == null) {
            return defaultValue;
        }
        
        try {
            return Double.parseDouble(value);
        } catch (NumberFormatException e) {
            logger.warn("Invalid double value for key '{}': {}. Using default: {}", key, value, defaultValue);
            return defaultValue;
        }
    }
    
    public static void validateRequired(Properties properties, String... requiredKeys) {
        for (String key : requiredKeys) {
            if (!properties.containsKey(key) || properties.getProperty(key).trim().isEmpty()) {
                throw new IllegalArgumentException("Required configuration property missing: " + key);
            }
        }
    }
    
    public static Properties mergeProperties(Properties base, Properties override) {
        Properties merged = new Properties();
        merged.putAll(base);
        merged.putAll(override);
        return merged;
    }
}