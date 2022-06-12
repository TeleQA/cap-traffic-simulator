package azerconnect.az;

import lombok.Getter;
import lombok.Setter;

@Getter
@Setter
public class Configuration {
    private   String bootstrapServer = "192.168.0.110:9092";
    private  String mcc = "400";
    private String mnc = "02";
    private String subscriberTopic = "subsc_topic";
    private String acrTopic = "chunk_exited_topic";
    private String schedulerTopic = "scheduler_topic";
    private String answerTopic = "answer_topic";
    private String callReleaseTopic = "call_release_topic";
    private int smsServiceKey = 205;
    private int callServiceKey = 201;
    private int roamingServiceKey = 200;
    private String smscAddress = "994500000344";
    private String mode;
    private String localGt;
    private String remoteGt;
}
