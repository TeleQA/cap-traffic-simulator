package azerconnect.az.simulator.listener;

import azerconnect.az.simulator.dto.CallRecord;
import azerconnect.az.simulator.enums.CallState;
import azerconnect.az.simulator.service.TimerSchedulerService;
import azrc.az.isup.enums.CodingStandard;
import azrc.az.sigtran.cap.CAPDialogue;
import azrc.az.sigtran.cap.CAPDialogueV3;
import azrc.az.sigtran.cap.CAPUser;
import azrc.az.sigtran.cap.api.IApplyChargingArg;
import azrc.az.sigtran.cap.api.IEstablishTemporaryConnectionArg;
import azrc.az.sigtran.cap.api.IReleaseCallArg;
import azrc.az.sigtran.cap.api.RequestReportBCSMEventArg;
import azrc.az.sigtran.cap.callcontrol.general.EventTypeBCSM;
import azrc.az.sigtran.cap.callcontrol.general.EventTypeSMS;
import azrc.az.sigtran.cap.callcontrol.general.ReleaseCallArg;
import azrc.az.sigtran.cap.parameters.CapUAbortReason;
import azrc.az.sigtran.cap.parameters.ITU.Q_850.Cause;
import azrc.az.sigtran.cap.parameters.MiscCallInfo;
import azrc.az.sigtran.cap.smscontrol.v3.EventReportSMSArg;
import azrc.az.sigtran.tcap.primitives.Termination;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Random;
import java.util.concurrent.ScheduledFuture;

public class SimulatorCapListener extends CAPUser {
    private final static Logger logger = LoggerFactory.getLogger(SimulatorCapListener.class);
    private final TimerSchedulerService timerSchedulerService;

    public SimulatorCapListener(TimerSchedulerService timerSchedulerService) {
        this.timerSchedulerService = timerSchedulerService;
    }

    @Override
    public void onCAPRequestReportBCSMEvent(Short invokeID,
                                            RequestReportBCSMEventArg requestReportBCSMEventArg,
                                            CAPDialogue capDialogue) {
        long dialogId = capDialogue.getDialogueId();
        logger.info("RRB Event received. dialogId = " + dialogId);
        CallRecord callRecord = (CallRecord) capDialogue.getAttachment();
        int version = capDialogue.getCapApplicationContext().getVersion();
        switch (version) {
            case 1: {
                azrc.az.sigtran.cap.callcontrol.v1.RequestReportBCSMEventArgImpl arg =
                        (azrc.az.sigtran.cap.callcontrol.v1.RequestReportBCSMEventArgImpl) requestReportBCSMEventArg;
                callRecord.setOAnswerRequested(arg.isEventTypeBCSMRequested(EventTypeBCSM.O_ANSWER));
                callRecord.setODisconnectRequested(arg.isEventTypeBCSMRequested(EventTypeBCSM.O_DISCONNECT));
                callRecord.setTAnswerRequested(arg.isEventTypeBCSMRequested(EventTypeBCSM.T_ANSWER));
                callRecord.setTDisconnectRequested(arg.isEventTypeBCSMRequested(EventTypeBCSM.T_DISCONNECT));
                break;
            }
            case 2: {
                azrc.az.sigtran.cap.callcontrol.v2.RequestReportBCSMEventArgImpl arg =
                        (azrc.az.sigtran.cap.callcontrol.v2.RequestReportBCSMEventArgImpl) requestReportBCSMEventArg;
                callRecord.setOAnswerRequested(arg.isEventTypeBCSMRequested(EventTypeBCSM.O_ANSWER));
                callRecord.setODisconnectRequested(arg.isEventTypeBCSMRequested(EventTypeBCSM.O_DISCONNECT));
                callRecord.setTAnswerRequested(arg.isEventTypeBCSMRequested(EventTypeBCSM.T_ANSWER));
                callRecord.setTDisconnectRequested(arg.isEventTypeBCSMRequested(EventTypeBCSM.T_DISCONNECT));
                break;
            }
            case 3: {
                azrc.az.sigtran.cap.callcontrol.v3.RequestReportBCSMEventArgImpl arg =
                        (azrc.az.sigtran.cap.callcontrol.v3.RequestReportBCSMEventArgImpl) requestReportBCSMEventArg;
                callRecord.setOAnswerRequested(arg.isEventTypeBCSMRequested(EventTypeBCSM.O_ANSWER));
                callRecord.setODisconnectRequested(arg.isEventTypeBCSMRequested(EventTypeBCSM.O_DISCONNECT));
                callRecord.setTAnswerRequested(arg.isEventTypeBCSMRequested(EventTypeBCSM.T_ANSWER));
                callRecord.setTDisconnectRequested(arg.isEventTypeBCSMRequested(EventTypeBCSM.T_DISCONNECT));
                break;
            }
            case 4: {
                azrc.az.sigtran.cap.callcontrol.v4.RequestReportBCSMEventArgImpl arg =
                        (azrc.az.sigtran.cap.callcontrol.v4.RequestReportBCSMEventArgImpl) requestReportBCSMEventArg;
                callRecord.setOAnswerRequested(arg.isEventTypeBCSMRequested(EventTypeBCSM.O_ANSWER));
                callRecord.setODisconnectRequested(arg.isEventTypeBCSMRequested(EventTypeBCSM.O_DISCONNECT));
                callRecord.setTAnswerRequested(arg.isEventTypeBCSMRequested(EventTypeBCSM.T_ANSWER));
                callRecord.setTDisconnectRequested(arg.isEventTypeBCSMRequested(EventTypeBCSM.T_DISCONNECT));
                break;
            }
            default:
                logger.warn("Unhandled CAP version for RRB. version=" + version + " dialogId=" + dialogId);
        }
    }

    @Override
    public void onCAPEstablishTemporaryConnection(Short invokeId,
                                                  IEstablishTemporaryConnectionArg establishTemporaryConnectionArg,
                                                  CAPDialogue dialogue) {
        try {
            Cause cause = new Cause();
            cause.setLocation(Cause.Location.LN);
            cause.setCodingStandard(CodingStandard.CCITT);
            cause.setCauseValue(Cause.CauseValue.NORMAL);
            ReleaseCallArg releaseCallArg = new ReleaseCallArg(cause);
            dialogue.sendCAPReleaseCall(releaseCallArg);
            logger.debug("ETCHandling: Sending release call. DialogId=" + dialogue.getDialogueId());
        } catch (Exception e) {
            logger.error("ETCHandling: Error occurred during release call. DialogId=" + dialogue.getDialogueId());
        }
        dialogue.requestClose(Termination.BASIC);
    }

    @Override
    public void onCAPApplyCharging(Short invokeId, IApplyChargingArg applyChargingArg, CAPDialogue capDialogue) {
        long dialogId = capDialogue.getDialogueId();
        logger.debug("CAPApplyCharging event received. dialogId = " + dialogId);

        // maxCallPeriodDuration is in 100ms units
        int nextCallPeriodDuration = applyChargingArg
                .getaChBillingChargingCharacteristics()
                .getcAMELAChBillingChargingCharacteristics()
                .getTimeDurationCharging().getMaxCallPeriodDuration() * 100;

        CallRecord callRecord = (CallRecord) capDialogue.getAttachment();

        try {
            long scpResponseTime = System.currentTimeMillis() - callRecord.getRequestTime();
            if (scpResponseTime > 50) {
                logger.warn("ACRReceived: Too late response from SCP. DialogId=" + capDialogue.getDialogueId());
            }

            switch (callRecord.getCallState()) {
                case INITIAL: {
                    int answerAfterSeconds = new Random().nextInt((10 - 5) + 1) + 5;
                    ScheduledFuture answerTimer = timerSchedulerService.scheduleAnswerTimer(dialogId, answerAfterSeconds);
                    ScheduledFuture disconnectTimer = timerSchedulerService.scheduleDisconnectTimer(dialogId,
                            callRecord.getCallDuration() + answerAfterSeconds);
                    callRecord.setAnswerTimer(answerTimer);
                    callRecord.setDisconnectTimer(disconnectTimer);
                    callRecord.setCallState(CallState.INITIAL);
                    logger.debug("First CAPApplyCharging event received. dialogId = " + dialogId);

                    if (Math.abs((callRecord.getCallDuration() + answerAfterSeconds)
                            - (nextCallPeriodDuration + answerAfterSeconds)) <= 2000) {
                        // disconnect arrives within 2s of next chunk — skip the next-chunk timer
                        break;
                    }
                    ScheduledFuture nextChunkTimer = timerSchedulerService.scheduleChunkTimer(dialogId,
                            nextCallPeriodDuration + answerAfterSeconds * 1000);
                    callRecord.setNextChunkTimer(nextChunkTimer);
                    break;
                }
                case ANSWERED: {
                    ScheduledFuture nextChunkTimer = timerSchedulerService.scheduleConsequenceChunkTimer(dialogId,
                            nextCallPeriodDuration);
                    callRecord.setNextChunkTimer(nextChunkTimer);
                    callRecord.setChunkUsageStartTime(System.currentTimeMillis());
                    if (nextCallPeriodDuration < 3000) {
                        logger.warn("Chunk too small. dialogId = " + dialogId
                                + " chunkSize = " + nextCallPeriodDuration);
                    }
                    logger.debug("Consequence CAPApplyCharging event received. dialogId = " + dialogId
                            + " nextCallDuration = " + nextCallPeriodDuration);
                    break;
                }
                default:
                    break;
            }
        } catch (Throwable t) {
            logger.error("Error occurred during handling CAPApplyCharging event. dialogId = " + dialogId, t);
        }
    }

    @Override
    public void onCAPActivityTest(Short invokeId, CAPDialogue capDialogue) {
        try {
            capDialogue.sendUAbortRequest(CapUAbortReason.APPLICATION_TIMER_EXPIRED);
            logger.info("Activity test response sent. DialogId=" + capDialogue.getDialogueId());
        } catch (Exception e) {
            logger.error("Error occurred during activity test respond");
        }
    }

    @Override
    public void onCAPReleaseCall(Short invoke, IReleaseCallArg releaseCallArg, CAPDialogue capDialogue) {
        CallRecord callRecord = (CallRecord) capDialogue.getAttachment();
        if (callRecord != null) {
            callRecord.terminateTimers();
        }
        capDialogue.requestClose(Termination.BASIC);
    }

    @Override
    public void onCAPContinueSms(Short invokeId, CAPDialogue capDialogue) {
        try {
            EventReportSMSArg eventReportSMSArg = new EventReportSMSArg();
            eventReportSMSArg.setEventTypeSMS(EventTypeSMS.O_SMS_SUBMISSION);
            eventReportSMSArg.setMiscCallInfo(new MiscCallInfo());
            ((CAPDialogueV3) capDialogue).sendCAPEventReportSMS(eventReportSMSArg);
            capDialogue.requestClose(Termination.BASIC);
            logger.debug("CAPContinueSms event received. dialogId = " + capDialogue.getDialogueId());
        } catch (Exception e) {
            logger.error("Error occurred during handle CAPContinueSMS event. dialogId="
                    + capDialogue.getDialogueId(), e);
        }
    }
}
