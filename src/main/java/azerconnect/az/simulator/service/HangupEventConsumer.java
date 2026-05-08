package azerconnect.az.simulator.service;

import azerconnect.az.simulator.config.Configuration;
import azerconnect.az.simulator.dto.HangupEvent;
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

public class HangupEventConsumer {
    private static final Logger logger = LoggerFactory.getLogger(HangupEventConsumer.class);

    private final ExecutorService poller = Executors.newSingleThreadExecutor(
            r -> new Thread(r, "HangupEventPoller"));
    private final ExecutorService dispatchWorkers = Executors.newFixedThreadPool(4,
            r -> new Thread(r, "HangupEventDispatcher"));

    private final ObjectMapper objectMapper = new ObjectMapper();
    private final GsmCamelService gsmCamelService;
    private final Configuration configuration;

    public HangupEventConsumer(GsmCamelService gsmCamelService, Configuration configuration) {
        this.gsmCamelService = gsmCamelService;
        this.configuration = configuration;
    }

    public void start() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, configuration.getKafkaBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, configuration.getHangupEventConsumerGroupId());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");

        poller.submit(() -> {
            try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(props)) {
                consumer.subscribe(List.of(configuration.getHangupEventTopic()));
                while (!Thread.currentThread().isInterrupted()) {
                    ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofMillis(50));
                    for (ConsumerRecord<String, byte[]> record : records) {
                        dispatchWorkers.submit(() -> dispatch(record));
                    }
                }
            } catch (Throwable t) {
                logger.error("Hangup event consumer terminated", t);
            }
        });
    }

    private void dispatch(ConsumerRecord<String, byte[]> record) {
        try {
            HangupEvent event = objectMapper.readValue(record.value(), HangupEvent.class);
            // testId is also the Kafka key per phone-simulator's contract; prefer body, fall back to key.
            String testId = event.getTestId() != null ? event.getTestId() : record.key();
            if (testId == null) {
                logger.warn("HangupEvent without testId received, skipping");
                return;
            }
            gsmCamelService.onHangup(testId, event.getReason());
        } catch (Throwable t) {
            logger.error("Failed to dispatch HangupEvent", t);
        }
    }

    public void stop() {
        poller.shutdownNow();
        dispatchWorkers.shutdownNow();
    }
}
