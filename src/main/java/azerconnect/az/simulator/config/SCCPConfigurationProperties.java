package azerconnect.az.simulator.config;

import azrc.az.sigtran.map.parameters.AddressNature;
import azrc.az.sigtran.map.parameters.ISDNAddressString;
import azrc.az.sigtran.map.parameters.SM_RP_OA;
import azrc.az.sigtran.sccp.address.NatureOfAddress;
import azrc.az.sigtran.sccp.address.RoutingIndicator;
import azrc.az.sigtran.sccp.address.SCCPAddress;
import azrc.az.sigtran.sccp.address.SubSystemNumber;
import azrc.az.sigtran.sccp.general.NumberingPlan;
import azrc.az.sigtran.sccp.general.configuration.SCCPConfiguration;
import azrc.az.sigtran.sccp.globaltitle.GT0100;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;
import lombok.Getter;
import lombok.Setter;

import java.io.FileInputStream;
import java.io.IOException;

@Getter
@Setter
public class SCCPConfigurationProperties extends SCCPConfiguration {
    private String nodeGlobalTitle;
    private SubSystemNumber nodeSsn;

    private static SCCPConfigurationProperties instance;

    public static SCCPConfigurationProperties getInstance() throws IOException {
        synchronized (SCCPConfigurationProperties.class) {
            if (instance == null) {
                instance = new SCCPConfigurationProperties().loadConfig();
            }
            return instance;
        }
    }

    private SCCPConfigurationProperties() {
    }

    public SCCPAddress getSccpAddress() {
        return new SCCPAddress(RoutingIndicator.ROUTE_ON_GT,
                new GT0100(0, NumberingPlan.ISDN_TELEPHONY, NatureOfAddress.INTERNATIONAL_NUMBER, nodeGlobalTitle),
                SubSystemNumber.MSC);
    }

    public SM_RP_OA getSmRpOa() {
        return new SM_RP_OA(new ISDNAddressString(AddressNature.INTERNATIONAL_NUMBER,
                azrc.az.sigtran.map.parameters.NumberingPlan.ISDN, nodeGlobalTitle));
    }

    private SCCPConfigurationProperties loadConfig() throws IOException {
        String configRoot = System.getProperty("configRoot");
        YAMLMapper yamlMapper = new YAMLMapper();
        return yamlMapper.readValue(new FileInputStream(configRoot + "/sccp-config.yaml"),
                SCCPConfigurationProperties.class);
    }
}
