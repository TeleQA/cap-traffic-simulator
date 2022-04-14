package azerconnect.az.model.messages;

import lombok.Getter;
import lombok.Setter;

@Setter
@Getter
public class CallReleaseMessage {
    private long dialogId;
    private int totalUsage;
}
