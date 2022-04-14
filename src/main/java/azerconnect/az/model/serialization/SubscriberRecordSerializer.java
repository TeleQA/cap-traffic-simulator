package azerconnect.az.model.serialization;

import azerconnect.az.model.SubscriberRecord;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.log4j.Logger;
import org.codehaus.jackson.map.ObjectMapper;

import java.io.IOException;
import java.util.Map;

public class SubscriberRecordSerializer implements Serializer<SubscriberRecord> {
    private final static Logger logger = Logger.getLogger(SubscriberRecordSerializer.class);
    private final static ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public void configure(Map<String, ?> map, boolean b) {

    }

    @Override
    public byte[] serialize(String s, SubscriberRecord subscriberRecord) {

        try {
            byte[] data = objectMapper.writeValueAsBytes(subscriberRecord);
            return data;
        } catch (IOException e) {
            logger.error("Error occurred during serialize Subscriber record: " + subscriberRecord, e);
        }
        return null;
    }

    @Override
    public void close() {

    }
}
