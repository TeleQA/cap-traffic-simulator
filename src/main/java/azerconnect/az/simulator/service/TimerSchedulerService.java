package azerconnect.az.simulator.service;

import azerconnect.az.simulator.client.SchedulerClient;
import azerconnect.az.simulator.dto.CallRecord;

import java.util.UUID;

public class TimerSchedulerService {

    private final SchedulerClient schedulerClient;

    public TimerSchedulerService(SchedulerClient schedulerClient) {
        this.schedulerClient = schedulerClient;
    }

    public UUID scheduleAnswerTimer(long dialogId, int afterSeconds) {
        return schedulerClient.enqueueAnswer(dialogId, afterSeconds * 1000L);
    }

    public UUID scheduleNextChunkTimer(long dialogId, int durationMs) {
        return schedulerClient.enqueueNextChunk(dialogId, durationMs);
    }

    public void cancelTimers(CallRecord callRecord) {
        if (callRecord.getAnswerTimerId() != null) {
            schedulerClient.cancel(callRecord.getAnswerTimerId());
        }
        if (callRecord.getNextChunkTimerId() != null) {
            schedulerClient.cancel(callRecord.getNextChunkTimerId());
        }
    }
}
