package azerconnect.az.simulator.service;

import azerconnect.az.simulator.config.Configuration;
import azerconnect.az.simulator.dto.TimerEvent;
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
import java.util.function.LongConsumer;

public class TimerFireConsumer {
    private static final Logger logger = LoggerFactory.getLogger(TimerFireConsumer.class);

    private final ExecutorService pollerExecutor = Executors.newFixedThreadPool(2,
            new NamedThreadFactory("TimerFirePoller"));
    private final ExecutorService dispatchWorkers = Executors.newFixedThreadPool(8,
            new NamedThreadFactory("TimerFireDispatcher"));

    private final ObjectMapper objectMapper = new ObjectMapper();
    private final GsmCamelService gsmCamelService;
    private final Configuration configuration;

    public TimerFireConsumer(GsmCamelService gsmCamelService, Configuration configuration) {
        this.gsmCamelService = gsmCamelService;
        this.configuration = configuration;
    }

    public void start() {
        pollerExecutor.submit(() -> consume(
                configuration.getAnswerFireTopic(),
                configuration.getAnswerFireConsumerGroupId(),
                gsmCamelService::sendAnswer));

        pollerExecutor.submit(() -> consume(
                configuration.getNextChunkFireTopic(),
                configuration.getNextChunkFireConsumerGroupId(),
                gsmCamelService::applyChargingReport));
    }

    private void consume(String topic, String groupId, LongConsumer handler) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, configuration.getKafkaBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");

        try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            while (!Thread.currentThread().isInterrupted()) {
                ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofMillis(50));
                for (ConsumerRecord<String, byte[]> record : records) {
                    dispatchWorkers.submit(() -> dispatch(record.value(), handler, topic));
                }
            }
        } catch (Throwable t) {
            logger.error("Timer-fire consumer for topic {} terminated", topic, t);
        }
    }

    private void dispatch(byte[] payload, LongConsumer handler, String topic) {
        try {
            TimerEvent event = objectMapper.readValue(payload, TimerEvent.class);
            handler.accept(event.getDialogId());
        } catch (Throwable t) {
            logger.error("Failed to dispatch timer event from topic " + topic, t);
        }
    }

    public void stop() {
        pollerExecutor.shutdownNow();
        dispatchWorkers.shutdownNow();
    }

    private static final class NamedThreadFactory implements java.util.concurrent.ThreadFactory {
        private final String prefix;
        private int counter = 0;

        NamedThreadFactory(String prefix) {
            this.prefix = prefix;
        }

        @Override
        public synchronized Thread newThread(Runnable r) {
            return new Thread(r, prefix + "-" + (++counter));
        }
    }
}
