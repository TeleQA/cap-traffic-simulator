package azerconnect.az.simulator.service;

import azerconnect.az.simulator.config.Configuration;
import azerconnect.az.simulator.dto.CallRecord;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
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
    private final Configuration configuration;

    public CallConsumerService(GsmCamelService gsmCamelService, Configuration configuration) {
        this.gsmCamelService = gsmCamelService;
        this.configuration = configuration;
    }

    public void start() {
        Properties kafkaProperties = new Properties();
        kafkaProperties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, configuration.getKafkaBootstrapServers());
        kafkaProperties.put(ConsumerConfig.GROUP_ID_CONFIG, configuration.getKafkaConsumerGroupId());
        kafkaProperties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        kafkaProperties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        kafkaProperties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        kafkaProperties.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, configuration.getTps());

        kafkaConsumerExecutor.submit(() -> {
            try (KafkaConsumer<String, byte[]> kafkaConsumer = new KafkaConsumer<>(kafkaProperties)) {
                kafkaConsumer.subscribe(List.of(configuration.getCallEventTopic()));
                while (!Thread.currentThread().isInterrupted()) {
                    ConsumerRecords<String, byte[]> records = kafkaConsumer.poll(Duration.ofMillis(50));
                    if (records.isEmpty()) {
                        continue;
                    }
                    long batchStart = System.currentTimeMillis();
                    for (ConsumerRecord<String, byte[]> record : records) {
                        try {
                            CallRecord callRecord = objectMapper.readValue(record.value(), CallRecord.class);
                            callRecord.setTestId(record.key());
                            gsmCamelService.initiateCall(callRecord);
                        } catch (Throwable t) {
                            logger.error("Error occurred during handle event", t);
                        }
                    }
                    logger.info("TPS = " + records.count());
                    long elapsed = System.currentTimeMillis() - batchStart;
                    if (elapsed < 1000) {
                        Thread.sleep(1000 - elapsed);
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
    }

    public void stop() {
        kafkaConsumerExecutor.shutdownNow();
    }
}
