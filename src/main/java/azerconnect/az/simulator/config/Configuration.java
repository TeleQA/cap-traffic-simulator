package azerconnect.az.simulator.config;

import azrc.az.sigtran.sccp.address.NatureOfAddress;
import azrc.az.sigtran.sccp.address.RoutingIndicator;
import azrc.az.sigtran.sccp.address.SCCPAddress;
import azrc.az.sigtran.sccp.address.SubSystemNumber;
import azrc.az.sigtran.sccp.globaltitle.GT0100;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;
import lombok.Getter;
import lombok.Setter;

import java.io.FileInputStream;
import java.io.IOException;

@Getter
@Setter
public class Configuration {
    /** "msc" (default) drives the cap-simulator MSC role; "scp" runs the SCP responder. */
    private String mode = "msc";
    /** Granted call period per ApplyCharging chunk in 100ms units (default 3600 = 6 minutes). */
    private Integer scpChunkDeciseconds = 3600;

    private String kafkaBootstrapServers;
    private String kafkaConsumerGroupId = "cap-simulator";
    private String mcc = "400";
    private String mnc = "02";
    private Integer smsServiceKey = 205;
    private Integer callServiceKey = 201;
    private Integer roamingServiceKey = 200;
    private Integer roamingMtServiceKey = 101;
    private String smscAddress = "994500000344";
    private String callEventTopic;
    private String localGt;
    private String remoteGt;
    private Integer tps;

    private String schedulerBaseUrl = "http://localhost:8080";
    private Integer schedulerConnectTimeoutMs = 1000;
    private Integer schedulerReadTimeoutMs = 2000;
    private String answerFireTopic = "cap-simulator-answer-fire";
    private String nextChunkFireTopic = "cap-simulator-next-chunk-fire";
    private String answerFireConsumerGroupId = "cap-simulator-answer";
    private String nextChunkFireConsumerGroupId = "cap-simulator-next-chunk";
    private String hangupEventTopic = "hangup-event-topic";
    private String hangupEventConsumerGroupId = "cap-simulator-hangup";

    private static Configuration instance;

    public static Configuration getInstance() throws IOException {
        synchronized (Configuration.class) {
            if (instance == null) {
                instance = new Configuration().loadConfig();
            }
            return instance;
        }
    }

    private Configuration() {
    }

    private Configuration loadConfig() throws IOException {
        String configRoot = System.getProperty("configRoot");
        YAMLMapper yamlMapper = new YAMLMapper();
        return yamlMapper.readValue(new FileInputStream(configRoot + "/application.yaml"), Configuration.class);
    }

    public SCCPAddress getCalledNodeAddress() {
        GT0100 calledNodeGt = new GT0100(0, azrc.az.sigtran.sccp.general.NumberingPlan.ISDN_TELEPHONY,
                NatureOfAddress.INTERNATIONAL_NUMBER, remoteGt);
        return new SCCPAddress(RoutingIndicator.ROUTE_ON_GT, null, calledNodeGt, SubSystemNumber.CAP);
    }

    public SCCPAddress getCallingNodeAddress() {
        GT0100 callingNodeGt = new GT0100(0, azrc.az.sigtran.sccp.general.NumberingPlan.ISDN_TELEPHONY,
                NatureOfAddress.INTERNATIONAL_NUMBER, localGt);
        return new SCCPAddress(RoutingIndicator.ROUTE_ON_GT, null, callingNodeGt, SubSystemNumber.CAP);
    }
}
