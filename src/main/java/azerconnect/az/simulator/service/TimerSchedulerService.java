package azerconnect.az.simulator.service;

import azerconnect.az.simulator.dto.TimerEvent;
import azerconnect.az.simulator.enums.EventType;
import org.apache.log4j.Logger;

import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

public class TimerSchedulerService {

    public static final ConcurrentLinkedQueue<TimerEvent> eventQueue = new ConcurrentLinkedQueue<>();
    private final Logger logger = Logger.getLogger(TimerSchedulerService.class);

    private final ScheduledExecutorService answerTimerScheduler =
            Executors.newSingleThreadScheduledExecutor(r -> new Thread(r, "AnswerTimeScheduler"));
    private final ScheduledExecutorService chunkTimerScheduler =
            Executors.newSingleThreadScheduledExecutor(r -> new Thread(r, "ChunkTimerScheduler"));
    private final ScheduledExecutorService consequenceChunkScheduler =
            Executors.newSingleThreadScheduledExecutor(r -> new Thread(r, "ConsequenceChunkTimerScheduler"));
    private final ScheduledExecutorService disconnectTimerScheduler =
            Executors.newSingleThreadScheduledExecutor(r -> new Thread(r, "DisconnectTimerScheduler"));

    private final ExecutorService eventProcessors =
            Executors.newFixedThreadPool(1, r -> new Thread(r, "SimulatorEventProcessor"));

    public TimerSchedulerService(GsmCamelService gsmCamelService) {
        Executors.newSingleThreadExecutor().submit(() -> {
            while (true) {
                TimerEvent event = eventQueue.poll();
                if (event == null) {
                    Thread.sleep(5);
                    continue;
                }
                eventProcessors.submit(() -> {
                    switch (event.getEventType()) {
                        case ANSWER:
                            gsmCamelService.sendAnswer(event.getDialogId());
                            break;
                        case DISCONNECT:
                            gsmCamelService.applyChargingLastReport(event.getDialogId());
                            break;
                        case NEXT_CHUNK:
                            gsmCamelService.applyChargingReport(event.getDialogId());
                            break;
                    }
                });
            }
        });
    }

    public ScheduledFuture scheduleDisconnectTimer(Long dialogId, int afterSeconds) {
        return disconnectTimerScheduler.schedule(
                () -> eventQueue.offer(new TimerEvent(dialogId, EventType.DISCONNECT)),
                afterSeconds, TimeUnit.SECONDS);
    }

    public ScheduledFuture scheduleAnswerTimer(Long dialogId, int afterSeconds) {
        return answerTimerScheduler.schedule(
                () -> eventQueue.offer(new TimerEvent(dialogId, EventType.ANSWER)),
                afterSeconds, TimeUnit.SECONDS);
    }

    public ScheduledFuture scheduleChunkTimer(Long dialogId, int duration) {
        return chunkTimerScheduler.schedule(
                () -> eventQueue.offer(new TimerEvent(dialogId, EventType.NEXT_CHUNK)),
                duration, TimeUnit.MILLISECONDS);
    }

    public ScheduledFuture scheduleConsequenceChunkTimer(Long dialogId, int duration) {
        return consequenceChunkScheduler.schedule(
                () -> eventQueue.offer(new TimerEvent(dialogId, EventType.NEXT_CHUNK)),
                duration, TimeUnit.MILLISECONDS);
    }
}
