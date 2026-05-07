package azerconnect.az.simulator.dto;

import azerconnect.az.simulator.enums.CallState;
import lombok.Data;

import java.util.concurrent.ScheduledFuture;

@Data
public class CallRecord {
    private int serviceKey;
    private boolean smsRecord;
    private boolean mtCall;
    private String callingParty;
    private String calledParty;
    private String imsi;
    private String forwardToNumber;
    private String mscNumber;
    private String vlrAddress;
    private int lac;
    private int cellId;
    private int callDuration;
    private long callStartTime;
    private long callEndTime;
    private boolean oAnswerRequested;
    private boolean oDisconnectRequested;
    private boolean tAnswerRequested;
    private boolean tDisconnectRequested;
    private ScheduledFuture disconnectTimer;
    private ScheduledFuture answerTimer;
    private ScheduledFuture nextChunkTimer;
    private Long chunkUsageStartTime;
    private long requestTime;
    private long achStartTime;
    private CallState callState;

    public CallRecord() {
        this.callState = CallState.INITIAL;
    }

    public void terminateTimers() {
        if (disconnectTimer != null) disconnectTimer.cancel(false);
        if (answerTimer != null) answerTimer.cancel(false);
        if (nextChunkTimer != null) nextChunkTimer.cancel(false);
    }
}
