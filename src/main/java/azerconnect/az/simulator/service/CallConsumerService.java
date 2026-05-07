package azerconnect.az.simulator.service;

import azerconnect.az.simulator.config.Configuration;
import azerconnect.az.simulator.dto.CallRecord;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.codehaus.jackson.map.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class CallConsumerService {

    private final Logger logger = LoggerFactory.getLogger(CallConsumerService.class);
    private final ExecutorService kafkaConsumerExecutor = Executors.newSingleThreadExecutor();
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final GsmCamelService gsmCamelService;

    public CallConsumerService(GsmCamelService gsmCamelService) {
        this.gsmCamelService = gsmCamelService;
    }

    public void start() throws Exception {
        Configuration configuration = Configuration.getInstance();

        Properties kafkaProperties = new Properties();
        kafkaProperties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, configuration.getKafkaBootstrapServers());
        kafkaProperties.put(ConsumerConfig.GROUP_ID_CONFIG, configuration.getKafkaConsumerGroupId());
        kafkaProperties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        kafkaProperties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        kafkaProperties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");

        KafkaConsumer<String, byte[]> kafkaConsumer = new KafkaConsumer<>(kafkaProperties);
        kafkaConsumer.subscribe(List.of(configuration.getCallEventTopic()));

        kafkaConsumerExecutor.submit(() -> {
            int count = 0;
            while (!Thread.currentThread().isInterrupted()) {
                ConsumerRecords<String, byte[]> records = kafkaConsumer.poll(Duration.ofMillis(50));
                for (ConsumerRecord<String, byte[]> record : records) {
                    count++;
                    if (count >= configuration.getTps()) {
                        logger.info("TPS = " + count);
                        count = 0;
                        Thread.sleep(1000);
                    }
                    try {
                        CallRecord callRecord = objectMapper.readValue(record.value(), CallRecord.class);
                        gsmCamelService.initiateCall(callRecord);
                    } catch (Throwable t) {
                        logger.error("Error occurred during handle event", t);
                    }
                }
            }
            kafkaConsumer.close();
        });
    }

    public void stop() {
        kafkaConsumerExecutor.shutdown();
    }
}
