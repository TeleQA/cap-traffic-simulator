package azerconnect.az.scp;

import dev.ocean.isup.enums.CodingStandard;
import dev.ocean.sigtran.cap.CAPDialogue;
import dev.ocean.sigtran.cap.CAPDialogueV2;
import dev.ocean.sigtran.cap.CAPUser;
import dev.ocean.sigtran.cap.api.AChBillingChargingCharacteristics;
import dev.ocean.sigtran.cap.api.CAMELAChBillingChargingCharacteristics;
import dev.ocean.sigtran.cap.api.EventReportBCSMArg;
import dev.ocean.sigtran.cap.api.InitialDpArg;
import dev.ocean.sigtran.cap.callcontrol.general.ApplyChargingReportArg;
import dev.ocean.sigtran.cap.callcontrol.general.MonitorMode;
import dev.ocean.sigtran.cap.callcontrol.general.ReleaseCallArg;
import dev.ocean.sigtran.cap.callcontrol.v2.ApplyChargingArg;
import dev.ocean.sigtran.cap.callcontrol.v2.RequestReportBCSMEventArgImpl;
import dev.ocean.sigtran.cap.callcontrol.v2.TimeDurationCharging;
import dev.ocean.sigtran.cap.parameters.ITU.Q_850.Cause;
import dev.ocean.sigtran.cap.parameters.LegType;
import dev.ocean.sigtran.cap.parameters.SendingSideID;
import dev.ocean.sigtran.tcap.primitives.Termination;
import org.apache.log4j.Logger;

public class ScpSimulatorListener extends CAPUser {
    private static final Logger logger = Logger.getLogger(ScpSimulatorListener.class);

    @Override
    public void onCAPInitialDpIndication(Short invokeID, InitialDpArg initialDpArg, CAPDialogue capDialogue) {
        try {
            CAPDialogueV2 capDialogueV2 = (CAPDialogueV2) capDialogue;
            RequestReportBCSMEventArgImpl requestReportBCSMEventArg = new RequestReportBCSMEventArgImpl();
            requestReportBCSMEventArg.requestOAbandon(MonitorMode.NOTIFY_AND_CONTINUE);
            requestReportBCSMEventArg.requestOAnswerEvent(MonitorMode.NOTIFY_AND_CONTINUE);
            capDialogueV2.sendCAPRequestReportBCSMEvent(requestReportBCSMEventArg);
            //
            ApplyChargingArg applyChargingArg = new ApplyChargingArg();
            applyChargingArg.setPartyToCharge(new SendingSideID(LegType.LEG1));
            TimeDurationCharging timeDurationCharging = new TimeDurationCharging(3600);
            CAMELAChBillingChargingCharacteristics camelaChBillingChargingCharacteristics =
                    new CAMELAChBillingChargingCharacteristics(timeDurationCharging);

            AChBillingChargingCharacteristics aChBillingChargingCharacteristics =
                    new AChBillingChargingCharacteristics(camelaChBillingChargingCharacteristics);

            applyChargingArg.setaChBillingChargingCharacteristics(aChBillingChargingCharacteristics);
            capDialogueV2.sendCAPApplyCharging(applyChargingArg);
            capDialogueV2.sendCAPContinue();
            capDialogueV2.requestDelimiter();
        } catch (Exception e) {
            logger.error("Error occurred during handle CAPInitialDp. dialogId =  " + capDialogue.getDialogueId(), e);
        }
    }

    @Override
    public void onCAPEventReportBCSM(Short invokeID, EventReportBCSMArg eventReportBCSM, CAPDialogue capDialogue) {
        super.onCAPEventReportBCSM(invokeID, eventReportBCSM, capDialogue);
    }

    @Override
    public void onCAPApplyChargingReport(Short invokeId, ApplyChargingReportArg applyChargingReportArg, CAPDialogue capDialogue) {
        CAPDialogueV2 capDialogueV2 = (CAPDialogueV2) capDialogue;
        try {
            if (applyChargingReportArg.getCAMELCallResult().getTimeDurationChargingResult().isLegActive()) {
                ApplyChargingArg applyChargingArg = new ApplyChargingArg();
                applyChargingArg.setPartyToCharge(new SendingSideID(LegType.LEG1));
                TimeDurationCharging timeDurationCharging = new TimeDurationCharging(3600);
                CAMELAChBillingChargingCharacteristics camelaChBillingChargingCharacteristics = new CAMELAChBillingChargingCharacteristics(timeDurationCharging);
                AChBillingChargingCharacteristics aChBillingChargingCharacteristics = new AChBillingChargingCharacteristics(camelaChBillingChargingCharacteristics);
                applyChargingArg.setaChBillingChargingCharacteristics(aChBillingChargingCharacteristics);
                capDialogueV2.sendCAPApplyCharging(applyChargingArg);
                capDialogueV2.requestDelimiter();
            } else {

                Cause cause = new Cause();
                cause.setCauseValue(Cause.CauseValue.NORMAL_CALL_CLEARING);
                cause.setLocation(Cause.Location.U);
                cause.setCodingStandard(CodingStandard.CCITT);
                ReleaseCallArg releaseCallArg = new ReleaseCallArg(cause);
                capDialogueV2.sendCAPReleaseCall(releaseCallArg);
                capDialogueV2.requestClose(Termination.BASIC);
            }
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}
