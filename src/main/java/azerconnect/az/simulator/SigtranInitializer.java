package azerconnect.az.simulator;

import azerconnect.az.simulator.service.GsmCamelService;
import org.apache.log4j.PropertyConfigurator;

public class SigtranInitializer {

    public void initialize() throws Exception {
        PropertyConfigurator.configure("./config/log4j.properties");
        GsmCamelService.getInstance();
    }

    public static void main(String[] args) {
        try {
            new SigtranInitializer().initialize();
        } catch (Throwable t) {
            t.printStackTrace();
        }
    }
}
