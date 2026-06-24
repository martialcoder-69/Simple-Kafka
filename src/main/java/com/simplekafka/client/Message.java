package com.simplekafka.client;

public class Message {
    private final byte[] key;
    private final byte[] value;
    private final long timestamp;

    public Message(byte[] key, byte[] value){
        this.key = key;
        this.value = value;
        this.timestamp = System.currentTimeMillis();
    }

    public byte[] getKey(){
        return key;
    }

    public byte[] getValue(){
        return value;
    }

    public long getTimestamp(){
        return timestamp;
    }
    
}
