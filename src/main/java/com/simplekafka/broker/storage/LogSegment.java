package com.simplekafka.broker.storage;

import com.simplekafka.client.Message;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * Represents a single physical file segment on the disk.
 * Handles Efficient I/O using Java NIO, creating both the .log and .index files.
 */
public class LogSegment {
    private final FileChannel logChannel;
    private final FileChannel indexChannel;
    private final long baseOffset;
    private long currentSize;
    private int nextRelativeOffset;

    public LogSegment(Path directory, long baseOffset) throws IOException {
        this.baseOffset = baseOffset;
        
        // File Formats: Create standard .log and .index files
        File logFile = directory.resolve(baseOffset + ".log").toFile();
        File indexFile = directory.resolve(baseOffset + ".index").toFile();

        // Efficient I/O: Using NIO FileChannel instead of standard FileOutputStream
        this.logChannel = FileChannel.open(logFile.toPath(), StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
        this.indexChannel = FileChannel.open(indexFile.toPath(), StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
        
        // State Recovery: If the broker crashed, figure out where we left off based on file size
        this.currentSize = logChannel.size();
        this.nextRelativeOffset = (int) (indexChannel.size() / 8); // 8 bytes per index entry (4 for offset, 4 for position)
        
        // Move pointers to the end for appending
        logChannel.position(currentSize);
        indexChannel.position(indexChannel.size());
    }

    /**
     * Appends a message to the end of the log and updates the index.
     */
    public synchronized void append(Message message) throws IOException {
        // 1. Serialize the message into bytes
        byte[] keyBytes = message.getKey() == null ? new byte[0] : message.getKey();
        byte[] valueBytes = message.getValue() == null ? new byte[0] : message.getValue();
        
        // Structure: [TotalLength(4)] [Timestamp(8)] [KeyLength(4)] [KeyBytes] [ValueLength(4)] [ValueBytes]
        int totalLength = 8 + 4 + keyBytes.length + 4 + valueBytes.length;
        ByteBuffer buffer = ByteBuffer.allocate(4 + totalLength);
        
        buffer.putInt(totalLength);
        buffer.putLong(message.getTimestamp());
        buffer.putInt(keyBytes.length);
        buffer.put(keyBytes);
        buffer.putInt(valueBytes.length);
        buffer.put(valueBytes);
        buffer.flip();

        // 2. Index Files: Save the current position BEFORE writing the message
        long positionInLog = currentSize;
        writeIndex(nextRelativeOffset, positionInLog);

        // 3. Write to the .log file
        while (buffer.hasRemaining()) {
            currentSize += logChannel.write(buffer);
        }
        
        nextRelativeOffset++;
    }

    private void writeIndex(int relativeOffset, long position) throws IOException {
        // Write the mapping: Offset -> Byte Position
        ByteBuffer indexBuffer = ByteBuffer.allocate(8);
        indexBuffer.putInt(relativeOffset);
        indexBuffer.putInt((int) position);
        indexBuffer.flip();
        
        while (indexBuffer.hasRemaining()) {
            indexChannel.write(indexBuffer);
        }
    }

    public long getCurrentSize() {
        return currentSize;
    }

    /**
     * Reads a message at a specific global offset from this segment.
     */
    public synchronized Message read(long globalOffset) throws IOException {
        if (globalOffset < baseOffset || globalOffset >= baseOffset + nextRelativeOffset) {
            return null; // Offset is not in this segment
        }
        
        int relativeOffset = (int) (globalOffset - baseOffset);
        
        // 1. Read the position from the index file
        ByteBuffer indexBuffer = ByteBuffer.allocate(8);
        indexChannel.position((long) relativeOffset * 8);
        indexChannel.read(indexBuffer);
        indexBuffer.flip();
        
        int storedRelOffset = indexBuffer.getInt();
        int positionInLog = indexBuffer.getInt();
        
        // 2. Read the actual message from the log file
        logChannel.position(positionInLog);
        
        // Read length header first
        ByteBuffer headerBuffer = ByteBuffer.allocate(4);
        logChannel.read(headerBuffer);
        headerBuffer.flip();
        int totalLength = headerBuffer.getInt();
        
        // Read the rest of the message
        ByteBuffer messageBuffer = ByteBuffer.allocate(totalLength);
        logChannel.read(messageBuffer);
        messageBuffer.flip();
        
        long timestamp = messageBuffer.getLong();
        int keyLength = messageBuffer.getInt();
        byte[] key = new byte[keyLength];
        messageBuffer.get(key);
        
        int valueLength = messageBuffer.getInt();
        byte[] value = new byte[valueLength];
        messageBuffer.get(value);
        
        return new Message(key, value);
    }

    public void close() throws IOException {
        logChannel.close();
        indexChannel.close();
    }
}