package azerconnect.az.model.messages;

import lombok.Getter;
import lombok.Setter;

@Getter
@Setter
public class ChunkExitedMessage {
    private long dialogId;
    private int usage;
    private long eventTimeStamp;
}
