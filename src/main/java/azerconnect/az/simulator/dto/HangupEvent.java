package azerconnect.az.simulator.dto;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class HangupEvent {
    public static final String REASON_USER_HANGUP = "USER_HANGUP";

    private String testId;
    private String reason;
    private String hungUpAt;
    private int schemaVersion;
}
