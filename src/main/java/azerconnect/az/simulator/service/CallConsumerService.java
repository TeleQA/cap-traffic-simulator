package azerconnect.az.simulator.service;

import azerconnect.az.simulator.config.Configuration;
import azerconnect.az.simulator.dto.CallRecord;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.GetResponse;
import org.codehaus.jackson.map.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class CallConsumerService {

    private final Logger logger = LoggerFactory.getLogger(CallConsumerService.class);
    private final ExecutorService rabbitMqConsumer = Executors.newSingleThreadExecutor();
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final GsmCamelService gsmCamelService;

    public CallConsumerService(GsmCamelService gsmCamelService) {
        this.gsmCamelService = gsmCamelService;
    }

    public void start() throws Exception {
        Configuration configuration = Configuration.getInstance();
        ConnectionFactory connectionFactory = new ConnectionFactory();
        connectionFactory.setUri(configuration.getRabbitMqServer());
        Connection connection = connectionFactory.newConnection();
        Channel channel = connection.createChannel();

        boolean autoAck = true;
        rabbitMqConsumer.submit(() -> {
            int count = 0;
            while (true) {
                GetResponse message = channel.basicGet(configuration.getCallEventQueue(), autoAck);
                if (message == null) {
                    Thread.sleep(5);
                    continue;
                }
                count++;
                if (count >= configuration.getTps()) {
                    logger.info("TPS = " + count);
                    count = 0;
                    Thread.sleep(1000);
                }
                try {
                    CallRecord callRecord = objectMapper.readValue(message.getBody(), CallRecord.class);
                    gsmCamelService.initiateCall(callRecord);
                } catch (Throwable t) {
                    logger.error("Error occurred during handle event", t);
                }
            }
        });
    }

    public void stop() {
        rabbitMqConsumer.shutdown();
    }
}
