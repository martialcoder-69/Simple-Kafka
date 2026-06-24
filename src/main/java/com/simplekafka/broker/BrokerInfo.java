package com.simplekafka.broker;
import java.util.Objects;
public class BrokerInfo {
    private final int id;
    private final String host;
    private final int port;

    public BrokerInfo(int id, String host, int port){
        this.id = id;
        this.host = host;
        this.port = port;
    }

    public int getId(){
        return id;
    }

    public String getHost(){
        return host;
    }

    public int getPort(){
        return port;
    }

    public String getConnectionString(){
        return host + ":" + port;
    }

    @Override
    public boolean equals(Object o){
        if (this == o) return true;
        if (o==null || getClass() != o.getClass()) return false;
        BrokerInfo that = (BrokerInfo) o;
        return id == that.id && port == that.port && Objects.equals(host,that.host);

    }

    @Override
    public int hashCode(){
        return Objects.hash(id, host, port);
    }
    @Override
    public String toString(){
        return "BrokerInfo{" +
                "id=" + id +
                ", host='" + host + '\'' +
                ", port=" + port +
                '}';
    }
    

}
