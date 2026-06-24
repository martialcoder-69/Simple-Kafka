package com.simplekafka.client;

import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.nio.charset.StandardCharsets;

/**
 * The client application used to send Messages to the Kafka broker.
 */
public class SimpleProducer {
    private final String brokerHost;
    private final int brokerPort;
    private Socket socket;
    private DataOutputStream out;

    public SimpleProducer(String brokerHost, int brokerPort) {
        this.brokerHost = brokerHost;
        this.brokerPort = brokerPort;
    }

    /**
     * Establishes a TCP connection with the broker.
     */
    public void connect() throws IOException {
        socket = new Socket(brokerHost, brokerPort);
        out = new DataOutputStream(socket.getOutputStream());
        System.out.println("Producer successfully connected to broker at " + brokerHost + ":" + brokerPort);
    }

    /**
     * Serializes a message and streams it over the network to the broker.
     */
    public void send(String topic, int partition, Message message) throws IOException {
        if (socket == null || socket.isClosed()) {
            throw new IllegalStateException("Producer is not connected to the broker.");
        }

        // --- THE WIRE PROTOCOL ---
        out.writeInt(1); // 1 = PRODUCE request

        // 1. Send Topic Name
        byte[] topicBytes = topic.getBytes(StandardCharsets.UTF_8);
        out.writeInt(topicBytes.length); // First tell the broker how many bytes the topic name is
        out.write(topicBytes);           // Then send the actual characters

        // 2. Send Partition ID
        out.writeInt(partition);

        // 3. Serialize and Send the Message (Matching the exact format we used in LogSegment!)
        byte[] keyBytes = message.getKey() == null ? new byte[0] : message.getKey();
        byte[] valueBytes = message.getValue() == null ? new byte[0] : message.getValue();

        // Calculate size: Timestamp(8) + KeyLength(4) + Key(N) + ValueLength(4) + Value(N)
        int messagePayloadLength = 8 + 4 + keyBytes.length + 4 + valueBytes.length;

        out.writeInt(messagePayloadLength);       // Tell broker the size of the incoming message
        out.writeLong(message.getTimestamp());    // 8 bytes
        out.writeInt(keyBytes.length);            // 4 bytes
        out.write(keyBytes);                      // Variable bytes
        out.writeInt(valueBytes.length);          // 4 bytes
        out.write(valueBytes);                    // Variable bytes

        // Force the bytes out over the network
        out.flush();
        System.out.println("Sent message to topic '" + topic + "' [Partition " + partition + "]");
    }

    /**
     * Cleans up network resources.
     */
    public void close() throws IOException {
        if (out != null) out.close();
        if (socket != null) socket.close();
        System.out.println("Producer connection closed.");
    }
}