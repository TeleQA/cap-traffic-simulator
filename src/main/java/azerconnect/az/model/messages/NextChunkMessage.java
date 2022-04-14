package azerconnect.az.model.messages;

import lombok.Getter;
import lombok.Setter;

@Getter
@Setter
public class NextChunkMessage {
    private long dialogId;
    private int chunkDurationInSeconds;
}
