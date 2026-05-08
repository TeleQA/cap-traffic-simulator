package azerconnect.az.simulator.dto;

import azerconnect.az.simulator.enums.CallState;
import lombok.Data;

import java.util.UUID;

@Data
public class CallRecord {
    private String testId;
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
    private UUID answerTimerId;
    private UUID nextChunkTimerId;
    private Long chunkUsageStartTime;
    private long requestTime;
    private long achStartTime;
    private CallState callState;

    public CallRecord() {
        this.callState = CallState.INITIAL;
    }
}
