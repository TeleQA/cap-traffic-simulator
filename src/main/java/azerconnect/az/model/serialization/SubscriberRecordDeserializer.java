package azerconnect.az.model.serialization;

import azerconnect.az.model.SubscriberRecord;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.log4j.Logger;
import org.codehaus.jackson.map.ObjectMapper;


import java.io.IOException;
import java.util.Map;

public class SubscriberRecordDeserializer implements Deserializer<SubscriberRecord> {
    private final static Logger logger = Logger.getLogger(SubscriberRecordDeserializer.class);
    private final static ObjectMapper objectMapper = new ObjectMapper();
    @Override
    public void configure(Map<String, ?> map, boolean b) {

    }

    @Override
    public SubscriberRecord deserialize(String s, byte[] bytes) {
        try {
            return objectMapper.readValue(bytes, SubscriberRecord.class);
        } catch (IOException e) {
            logger.error("Error occurred during deserialize: ", e);
        }
        return null;
    }

    @Override
    public void close() {

    }
}
