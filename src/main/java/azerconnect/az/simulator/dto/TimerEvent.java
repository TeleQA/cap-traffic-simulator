package azerconnect.az.simulator.dto;

import azerconnect.az.simulator.enums.EventType;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class TimerEvent {
    private long dialogId;
    private EventType eventType;
}
