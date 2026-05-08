package azerconnect.az.simulator.client;

import azerconnect.az.simulator.config.Configuration;
import azerconnect.az.simulator.dto.TimerEvent;
import azerconnect.az.simulator.enums.EventType;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

public class SchedulerClient {
    private static final Logger logger = LoggerFactory.getLogger(SchedulerClient.class);

    private final HttpClient http;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final Configuration configuration;

    public SchedulerClient(Configuration configuration) {
        this.configuration = configuration;
        this.http = HttpClient.newBuilder()
                .connectTimeout(Duration.ofMillis(configuration.getSchedulerConnectTimeoutMs()))
                .build();
    }

    public UUID enqueueAnswer(long dialogId, long delayMs) {
        return enqueue(dialogId, EventType.ANSWER, delayMs, configuration.getAnswerFireTopic());
    }

    public UUID enqueueNextChunk(long dialogId, long delayMs) {
        return enqueue(dialogId, EventType.NEXT_CHUNK, delayMs, configuration.getNextChunkFireTopic());
    }

    private UUID enqueue(long dialogId, EventType eventType, long delayMs, String topic) {
        UUID id = UUID.randomUUID();
        try {
            byte[] payloadBytes = objectMapper.writeValueAsBytes(new TimerEvent(dialogId, eventType));
            String payloadB64 = Base64.getEncoder().encodeToString(payloadBytes);

            Map<String, Object> body = new LinkedHashMap<>();
            body.put("id", id.toString());
            body.put("delay_ms", delayMs);
            body.put("kafka_topic", topic);
            body.put("partition_key", String.valueOf(dialogId));
            body.put("payload", payloadB64);

            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(configuration.getSchedulerBaseUrl() + "/v1/timers"))
                    .timeout(Duration.ofMillis(configuration.getSchedulerReadTimeoutMs()))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofByteArray(objectMapper.writeValueAsBytes(body)))
                    .build();

            HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() != 201) {
                throw new RuntimeException("Scheduler enqueue failed HTTP " + response.statusCode()
                        + ": " + response.body());
            }
            return id;
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException("Failed to enqueue timer for dialogId=" + dialogId
                    + " eventType=" + eventType, e);
        }
    }

    public void cancel(UUID timerId) {
        try {
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(configuration.getSchedulerBaseUrl() + "/v1/timers/" + timerId))
                    .timeout(Duration.ofMillis(configuration.getSchedulerReadTimeoutMs()))
                    .DELETE()
                    .build();

            HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
            int status = response.statusCode();
            if (status != 204 && status != 404) {
                logger.warn("Scheduler cancel failed for {} HTTP {}: {}", timerId, status, response.body());
            }
        } catch (Exception e) {
            logger.warn("Scheduler cancel failed for {}: {}", timerId, e.getMessage());
        }
    }
}
