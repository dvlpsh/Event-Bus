package com.eventbus.utils;

import java.util.zip.CRC32;

public class CrcUtils {
    
    public static long calculateCrc32(byte[] data) {
        CRC32 crc32 = new CRC32();
        crc32.update(data);
        return crc32.getValue();
    }
    
    public static long calculateCrc32(byte[] data, int offset, int length) {
        CRC32 crc32 = new CRC32();
        crc32.update(data, offset, length);
        return crc32.getValue();
    }
    
    public static boolean verifyCrc32(byte[] data, long expectedCrc) {
        return calculateCrc32(data) == expectedCrc;
    }
    
    public static boolean verifyCrc32(byte[] data, int offset, int length, long expectedCrc) {
        return calculateCrc32(data, offset, length) == expectedCrc;
    }
}