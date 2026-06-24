package com.simplekafka.client;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.nio.charset.StandardCharsets;

/**
 * The client application used to fetch Messages from the Kafka broker.
 */
public class SimpleConsumer {
    private final String brokerHost;
    private final int brokerPort;
    private Socket socket;
    private DataOutputStream out;
    private DataInputStream in;

    public SimpleConsumer(String brokerHost, int brokerPort) {
        this.brokerHost = brokerHost;
        this.brokerPort = brokerPort;
    }

    /**
     * Establishes a TCP connection with the broker.
     */
    public void connect() throws IOException {
        socket = new Socket(brokerHost, brokerPort);
        out = new DataOutputStream(socket.getOutputStream());
        in = new DataInputStream(socket.getInputStream());
        System.out.println("Consumer successfully connected to broker at " + brokerHost + ":" + brokerPort);
    }

    /**
     * Sends a fetch request to the broker and waits for the message.
     */
    public Message fetch(String topic, int partition, long offset) throws IOException {
        if (socket == null || socket.isClosed()) {
            throw new IllegalStateException("Consumer is not connected to the broker.");
        }

        // --- THE FETCH PROTOCOL ---
        // 1. Send Request Type: We send '2' to tell the broker this is a FETCH request 
        // (We will need to update the Producer to send '1' for a PRODUCE request)
        out.writeInt(2);

        // 2. Send Topic Name
        byte[] topicBytes = topic.getBytes(StandardCharsets.UTF_8);
        out.writeInt(topicBytes.length);
        out.write(topicBytes);

        // 3. Send Partition ID
        out.writeInt(partition);

        // 4. Send the specific Offset we want to read
        out.writeLong(offset);
        out.flush();

        // --- READ THE BROKER'S RESPONSE ---
        int responseCode = in.readInt();
        if (responseCode == 0) {
            // Broker says: "No message found at this offset (yet)"
            return null;
        }

        // Read the exact message format back
        long timestamp = in.readLong();
        
        int keyLength = in.readInt();
        byte[] key = new byte[keyLength];
        in.readFully(key);
        
        int valueLength = in.readInt();
        byte[] value = new byte[valueLength];
        in.readFully(value);

        return new Message(key, value);
    }

    public void close() throws IOException {
        if (in != null) in.close();
        if (out != null) out.close();
        if (socket != null) socket.close();
        System.out.println("Consumer connection closed.");
    }
}