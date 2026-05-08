package azerconnect.az.simulator.listener;

import azerconnect.az.simulator.config.Configuration;
import azrc.az.isup.enums.CodingStandard;
import azrc.az.sigtran.cap.CAPDialogue;
import azrc.az.sigtran.cap.CAPDialogueV2;
import azrc.az.sigtran.cap.CAPDialogueV3;
import azrc.az.sigtran.cap.CAPUser;
import azrc.az.sigtran.cap.api.*;
import azrc.az.sigtran.cap.callcontrol.general.ApplyChargingReportArg;
import azrc.az.sigtran.cap.callcontrol.general.MonitorMode;
import azrc.az.sigtran.cap.callcontrol.general.ReleaseCallArg;
import azrc.az.sigtran.cap.callcontrol.v2.ApplyChargingArg;
import azrc.az.sigtran.cap.callcontrol.v2.RequestReportBCSMEventArgImpl;
import azrc.az.sigtran.cap.callcontrol.v2.TimeDurationCharging;
import azrc.az.sigtran.cap.parameters.ITU.Q_850.Cause;
import azrc.az.sigtran.cap.parameters.LegType;
import azrc.az.sigtran.cap.parameters.SendingSideID;
import azrc.az.sigtran.cap.smscontrol.v3.EventReportSMSArg;
import azrc.az.sigtran.tcap.primitives.Termination;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Minimal SCP responder for end-to-end testing. Behaviour:
 * <ul>
 *   <li>InitialDP (call): RRB requesting answer/disconnect on both legs, ApplyCharging chunk
 *       (size driven by {@code scpChunkDeciseconds}), Continue.</li>
 *   <li>ApplyChargingReport: leg active → grant another chunk; leg inactive (call ended) →
 *       ReleaseCall + close.</li>
 *   <li>InitialDpSMS: Continue (authorise submission), close on EventReportSMS.</li>
 *   <li>EventReportBCSM: log, no further action (we already track call lifecycle via ACR).</li>
 * </ul>
 * Always grants credit; this is not a billing engine, just a reactive peer that lets calls
 * proceed. Add rejection / slow-response knobs later if needed for negative testing.
 */
public class ScpSimulatorListener extends CAPUser {

    private static final Logger logger = LoggerFactory.getLogger(ScpSimulatorListener.class);

    private final Configuration configuration;

    public ScpSimulatorListener(Configuration configuration) {
        this.configuration = configuration;
    }

    @Override
    public void onCAPInitialDpIndication(Short invokeID, InitialDpArg initialDpArg, CAPDialogue capDialogue) {
        long dialogId = capDialogue.getDialogueId();
        try {
            CAPDialogueV2 capDialogueV2 = (CAPDialogueV2) capDialogue;

            // Subscribe to both O and T legs so both MO and MT calls are observable.
            RequestReportBCSMEventArgImpl rrb = new RequestReportBCSMEventArgImpl();
            rrb.requestOAbandon(MonitorMode.NOTIFY_AND_CONTINUE);
            rrb.requestOAnswerEvent(MonitorMode.NOTIFY_AND_CONTINUE);
            rrb.requestODisconnectEvent(MonitorMode.NOTIFY_AND_CONTINUE);
            rrb.requestTAnswerEvent(MonitorMode.NOTIFY_AND_CONTINUE);
            rrb.requestTDisconnectEvent(MonitorMode.NOTIFY_AND_CONTINUE);
            capDialogueV2.sendCAPRequestReportBCSMEvent(rrb);

            capDialogueV2.sendCAPApplyCharging(buildApplyCharging());
            capDialogueV2.sendCAPContinue();
            capDialogueV2.requestDelimiter();
            logger.debug("InitialDP handled. dialogId={} eventTypeBCSM={}", dialogId, initialDpArg.getEventTypeBCSM());
        } catch (Exception e) {
            logger.error("Error handling InitialDP. dialogId=" + dialogId, e);
        }
    }

    @Override
    public void onCAPApplyChargingReport(Short invokeId, ApplyChargingReportArg arg, CAPDialogue capDialogue) {
        long dialogId = capDialogue.getDialogueId();
        try {
            CAPDialogueV2 capDialogueV2 = (CAPDialogueV2) capDialogue;
            boolean legActive = arg.getCAMELCallResult().getTimeDurationChargingResult().isLegActive();
            if (legActive) {
                capDialogueV2.sendCAPApplyCharging(buildApplyCharging());
                capDialogueV2.requestDelimiter();
                logger.debug("ACR leg active, granted next chunk. dialogId={}", dialogId);
            } else {
                Cause cause = new Cause();
                cause.setCauseValue(Cause.CauseValue.NORMAL_CALL_CLEARING);
                cause.setLocation(Cause.Location.U);
                cause.setCodingStandard(CodingStandard.CCITT);
                capDialogueV2.sendCAPReleaseCall(new ReleaseCallArg(cause));
                capDialogueV2.requestClose(Termination.BASIC);
                logger.debug("ACR leg inactive (call ended), released. dialogId={}", dialogId);
            }
        } catch (Exception e) {
            logger.error("Error handling ApplyChargingReport. dialogId=" + dialogId, e);
        }
    }

    @Override
    public void onCAPEventReportBCSM(Short invokeID, EventReportBCSMArg eventReportBCSM, CAPDialogue capDialogue) {
        // ACR drives credit/lifecycle; ERBs are informational here.
        logger.debug("ERB received. dialogId={} eventType={}", capDialogue.getDialogueId(),
                eventReportBCSM.getEventTypeBCSM());
    }

    @Override
    public void onCAPInitialDpSmsIndication(Short invokeID, InitialDpSMSArg initialDpSMSArg, CAPDialogue capDialogue) {
        long dialogId = capDialogue.getDialogueId();
        try {
            CAPDialogueV3 capDialogueV3 = (CAPDialogueV3) capDialogue;
            capDialogueV3.sendCAPContinue();
            capDialogueV3.requestDelimiter();
            logger.debug("InitialDpSMS handled, sent Continue. dialogId={}", dialogId);
        } catch (Exception e) {
            logger.error("Error handling InitialDpSMS. dialogId=" + dialogId, e);
        }
    }

    @Override
    public void onCAPEventReportSMSIndication(Short invokeId, IEventReportSMSArg eventReportSMSArg, CAPDialogue capDialogue) {
        try {
            capDialogue.requestClose(Termination.BASIC);
            logger.debug("EventReportSMS received, closing dialogue. dialogId={}", capDialogue.getDialogueId());
        } catch (Exception e) {
            logger.error("Error closing SMS dialogue. dialogId=" + capDialogue.getDialogueId(), e);
        }
    }

    private ApplyChargingArg buildApplyCharging() {
        ApplyChargingArg applyChargingArg = new ApplyChargingArg();
        applyChargingArg.setPartyToCharge(new SendingSideID(LegType.LEG1));
        TimeDurationCharging timeDurationCharging = new TimeDurationCharging(configuration.getScpChunkDeciseconds());
        CAMELAChBillingChargingCharacteristics camel =
                new CAMELAChBillingChargingCharacteristics(timeDurationCharging);
        AChBillingChargingCharacteristics ach = new AChBillingChargingCharacteristics(camel);
        applyChargingArg.setaChBillingChargingCharacteristics(ach);
        return applyChargingArg;
    }
}
