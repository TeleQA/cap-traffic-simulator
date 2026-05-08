package azerconnect.az.simulator.service;

import azerconnect.az.simulator.config.Configuration;
import azerconnect.az.simulator.config.M3UAConfigurationProperties;
import azerconnect.az.simulator.config.SCCPConfigurationProperties;
import azerconnect.az.simulator.listener.ScpSimulatorListener;
import azrc.az.sigtran.Sigtran;
import azrc.az.sigtran.cap.CAPStack;
import azrc.az.sigtran.sccp.address.SubSystemNumber;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * SCP-side companion to {@link GsmCamelService}. Stands up the same azrc.az
 * sigtran stack but registers a CAP user that responds to incoming InitialDP
 * and ApplyChargingReport, so the cap-simulator (MSC) and phone-simulator can
 * be exercised end-to-end without a real OCS.
 */
public class ScpService {

    private static final Logger logger = LoggerFactory.getLogger(ScpService.class);

    private static ScpService instance;
    private final Configuration configuration;
    private Sigtran sigtranStack;
    private CAPStack capStack;

    private ScpService() throws Exception {
        this.configuration = Configuration.getInstance();
        this.initialize();
    }

    public static ScpService getInstance() throws Exception {
        synchronized (ScpService.class) {
            if (instance == null) {
                instance = new ScpService();
            }
            return instance;
        }
    }

    private void initialize() throws Exception {
        M3UAConfigurationProperties m3uaProps = M3UAConfigurationProperties.getInstance();
        SCCPConfigurationProperties sccpProps = SCCPConfigurationProperties.getInstance();

        sigtranStack = new Sigtran();
        sigtranStack.createM3UAStack(m3uaProps);
        sigtranStack.createSCCPStack(sccpProps);
        capStack = sigtranStack.createCAPStack("SCP-Simulator", 0, 2000000,
                36000, SubSystemNumber.CAP, 36000, 5);
        capStack.setCAPUser(new ScpSimulatorListener(configuration));

        Executors.newSingleThreadScheduledExecutor()
                .scheduleAtFixedRate(this::printActiveDialogs, 50, 50, TimeUnit.SECONDS);

        logger.info("SCP-Simulator started chunkDeciseconds={}", configuration.getScpChunkDeciseconds());
    }

    private void printActiveDialogs() {
        logger.info("ActiveDialogs: {}", capStack.getDialogues().keySet().stream()
                .map(Object::toString).collect(Collectors.joining("\n")));
    }
}
