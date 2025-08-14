package com.eventbus.utils;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.concurrent.TimeUnit;

public class TimeUtils {
    
    private static final DateTimeFormatter ISO_FORMATTER = DateTimeFormatter.ISO_LOCAL_DATE_TIME;
    private static final DateTimeFormatter SIMPLE_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    
    public static long currentTimeMillis() {
        return System.currentTimeMillis();
    }
    
    public static long currentTimeNanos() {
        return System.nanoTime();
    }
    
    public static String formatTimestamp(long timestamp) {
        return formatTimestamp(timestamp, SIMPLE_FORMATTER);
    }
    
    public static String formatTimestamp(long timestamp, DateTimeFormatter formatter) {
        LocalDateTime dateTime = LocalDateTime.ofInstant(Instant.ofEpochMilli(timestamp), ZoneId.systemDefault());
        return dateTime.format(formatter);
    }
    
    public static String formatISOTimestamp(long timestamp) {
        return formatTimestamp(timestamp, ISO_FORMATTER);
    }
    
    public static long parseTimestamp(String timestamp) {
        return parseTimestamp(timestamp, SIMPLE_FORMATTER);
    }
    
    public static long parseTimestamp(String timestamp, DateTimeFormatter formatter) {
        LocalDateTime dateTime = LocalDateTime.parse(timestamp, formatter);
        return dateTime.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
    }
    
    public static long parseISOTimestamp(String timestamp) {
        return parseTimestamp(timestamp, ISO_FORMATTER);
    }
    
    public static String formatDuration(long durationMs) {
        if (durationMs < 1000) {
            return durationMs + "ms";
        } else if (durationMs < 60000) {
            return String.format("%.1fs", durationMs / 1000.0);
        } else if (durationMs < 3600000) {
            return String.format("%.1fm", durationMs / 60000.0);
        } else if (durationMs < 86400000) {
            return String.format("%.1fh", durationMs / 3600000.0);
        } else {
            return String.format("%.1fd", durationMs / 86400000.0);
        }
    }
    
    public static long convertToMillis(long duration, TimeUnit unit) {
        return unit.toMillis(duration);
    }
    
    public static long convertFromMillis(long millis, TimeUnit unit) {
        return unit.convert(millis, TimeUnit.MILLISECONDS);
    }
    
    public static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
    
    public static void sleepUninterruptibly(long millis) {
        long remaining = millis;
        long end = System.currentTimeMillis() + millis;
        
        while (remaining > 0) {
            try {
                Thread.sleep(remaining);
                break;
            } catch (InterruptedException e) {
                remaining = end - System.currentTimeMillis();
            }
        }
    }
    
    public static boolean isExpired(long timestamp, long ttlMs) {
        return System.currentTimeMillis() - timestamp > ttlMs;
    }
    
    public static long getRemainingTTL(long timestamp, long ttlMs) {
        long remaining = ttlMs - (System.currentTimeMillis() - timestamp);
        return Math.max(0, remaining);
    }
}