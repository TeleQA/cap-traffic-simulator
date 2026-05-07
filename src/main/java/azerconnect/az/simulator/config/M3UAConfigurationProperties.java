package azerconnect.az.simulator.config;

import azrc.az.sigtran.m3ua.configuration.M3UAConfiguration;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;

import java.io.FileInputStream;
import java.io.IOException;

public class M3UAConfigurationProperties extends M3UAConfiguration {

    private static M3UAConfigurationProperties instance;

    public static M3UAConfigurationProperties getInstance() throws IOException {
        synchronized (M3UAConfigurationProperties.class) {
            if (instance == null) {
                instance = new M3UAConfigurationProperties().loadConfig();
            }
            return instance;
        }
    }

    private M3UAConfigurationProperties() {
    }

    private M3UAConfigurationProperties loadConfig() throws IOException {
        String configRoot = System.getProperty("configRoot");
        YAMLMapper yamlMapper = new YAMLMapper();
        return yamlMapper.readValue(new FileInputStream(configRoot + "/m3ua-config.yaml"),
                M3UAConfigurationProperties.class);
    }
}
