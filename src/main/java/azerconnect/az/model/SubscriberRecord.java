package azerconnect.az.model;

import lombok.Data;
import lombok.Getter;
import lombok.Setter;

@Data
@Getter
@Setter
public class SubscriberRecord {
    private int serviceKey;
    private boolean mtCall;
    private String callingParty;
    private String calledParty;
    private String imsi;
    private String mscNumber;
    private String vlrAddress;
    private int lac;
    private int cellId;
    private int callDuration;
}
