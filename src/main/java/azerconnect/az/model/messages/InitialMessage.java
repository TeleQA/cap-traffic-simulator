package azerconnect.az.model.messages;

import lombok.Getter;
import lombok.Setter;

@Getter
@Setter
public class InitialMessage {
    private long dialogId;
    private int answerAfterSeconds;
    private int totalCallDurationSeconds;
    private int chunkDurationInSeconds;
}
