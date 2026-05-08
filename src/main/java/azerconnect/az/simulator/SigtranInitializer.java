package azerconnect.az.simulator;

import azerconnect.az.simulator.config.Configuration;
import azerconnect.az.simulator.service.GsmCamelService;
import azerconnect.az.simulator.service.ScpService;
import org.apache.log4j.PropertyConfigurator;

public class SigtranInitializer {

    public void initialize() throws Exception {
        String configRoot = System.getProperty("configRoot", "./config");
        PropertyConfigurator.configure(configRoot + "/log4j.properties");
        Configuration configuration = Configuration.getInstance();
        if ("scp".equalsIgnoreCase(configuration.getMode())) {
            ScpService.getInstance();
        } else {
            GsmCamelService.getInstance();
        }
    }

    public static void main(String[] args) {
        try {
            new SigtranInitializer().initialize();
        } catch (Throwable t) {
            t.printStackTrace();
        }
    }
}
