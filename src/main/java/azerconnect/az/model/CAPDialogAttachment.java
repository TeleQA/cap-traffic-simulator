package azerconnect.az.model;

import lombok.Getter;
import lombok.Setter;

@Getter
@Setter
public class CAPDialogAttachment {
    private long requestTime;
    private int callTotalDuration;
    private long achStartTime;
    private boolean initialAcrSent = false;
    private boolean mtCall;
}
