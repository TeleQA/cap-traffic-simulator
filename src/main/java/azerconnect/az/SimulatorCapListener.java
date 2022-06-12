package azerconnect.az;

import azerconnect.az.model.CAPDialogAttachment;
import azerconnect.az.model.messages.CallReleaseMessage;
import azerconnect.az.model.messages.InitialMessage;
import azerconnect.az.model.messages.NextChunkMessage;
import azerconnect.az.service.TimerSchedulerService;
import dev.ocean.isup.enums.CodingStandard;
import dev.ocean.sigtran.cap.CAPDialogue;
import dev.ocean.sigtran.cap.CAPDialogueV2;
import dev.ocean.sigtran.cap.CAPDialogueV3;
import dev.ocean.sigtran.cap.CAPUser;
import dev.ocean.sigtran.cap.api.IApplyChargingArg;
import dev.ocean.sigtran.cap.api.IEstablishTemporaryConnectionArg;
import dev.ocean.sigtran.cap.api.IReleaseCallArg;
import dev.ocean.sigtran.cap.api.RequestReportBCSMEventArg;
import dev.ocean.sigtran.cap.callcontrol.general.EventTypeSMS;
import dev.ocean.sigtran.cap.callcontrol.general.ReleaseCallArg;
import dev.ocean.sigtran.cap.parameters.CapUAbortReason;
import dev.ocean.sigtran.cap.parameters.ITU.Q_850.Cause;
import dev.ocean.sigtran.cap.parameters.MiscCallInfo;
import dev.ocean.sigtran.cap.smscontrol.v3.EventReportSMSArg;
import dev.ocean.sigtran.tcap.primitives.Termination;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.log4j.Logger;
import org.codehaus.jackson.map.ObjectMapper;

import java.io.IOException;
import java.util.Random;
import java.util.UUID;


public class SimulatorCapListener extends CAPUser {
    private final static Logger logger = Logger.getLogger(SimulatorCapListener.class);
    private TimerSchedulerService timerSchedulerService;
    private final ObjectMapper objectMapper = new ObjectMapper();

    public SimulatorCapListener(TimerSchedulerService timerSchedulerService) {
        this.timerSchedulerService = timerSchedulerService;
    }

    @Override
    public void onCAPRequestReportBCSMEvent(Short invokeID, RequestReportBCSMEventArg requestReportBCSMEventArg, CAPDialogue capDialogue) {
        //TODO implement handling of RRB
        long dialogId = capDialogue.getDialogueId();
    }

    @Override
    public void onCAPEstablishTemporaryConnection(Short invokeId, IEstablishTemporaryConnectionArg establishTemporaryConnectionArg, CAPDialogue dialogue) {
        try {
            Cause cause = new Cause();
            cause.setLocation(Cause.Location.LN);
            cause.setCodingStandard(CodingStandard.CCITT);
            cause.setCauseValue(Cause.CauseValue.NORMAL);
            ReleaseCallArg releaseCallArg = new ReleaseCallArg(cause);
            dialogue.sendCAPReleaseCall(releaseCallArg);
            logger.debug("ETCHandling: Sending release call. DialogId="+dialogue.getDialogueId());
        }catch (Exception e){
            logger.error("ETCHandling: Error occurred during release call. DialogId="+dialogue.getDialogueId());
        }
        dialogue.requestClose(Termination.BASIC);
    }

    @Override
    public void onCAPApplyCharging(Short invokeId, IApplyChargingArg applyChargingArg, CAPDialogue capDialogue) {
        long dialogId = capDialogue.getDialogueId();
        // This value should be used to schedule timer
        int nextCallPeriodDuration = applyChargingArg
                .getaChBillingChargingCharacteristics()
                .getcAMELAChBillingChargingCharacteristics()
                .getTimeDurationCharging().getMaxCallPeriodDuration();
        // As maxCallPeriodDuration is measured in100 millisecond units let make some calculations
        nextCallPeriodDuration = nextCallPeriodDuration * 100;//ms

        CAPDialogAttachment capDialogAttachment = (CAPDialogAttachment) capDialogue.getAttachment();
        try {
            long scpResponseTime = System.currentTimeMillis() - capDialogAttachment.getRequestTime();

            if (scpResponseTime > 10) { //SCP Respond in 10msec.
                //logger.warn("ACRReceived: Too late response from SCP. DialogId=" + capDialogue.getDialogueId());
            }

            if (capDialogAttachment.isInitialAcrSent()) {
                NextChunkMessage nextChunkMessage = new NextChunkMessage();
                nextChunkMessage.setDialogId(dialogId);
                nextChunkMessage.setChunkDurationInSeconds(nextCallPeriodDuration);

                ProducerRecord producerRecord = new ProducerRecord(SigtranInitializer.getConfiguration().getSchedulerTopic(),
                        UUID.randomUUID().toString(), objectMapper.writeValueAsString(nextChunkMessage));
                producerRecord.headers().add("MESSAGE_TYPE", new byte[]{1});
                timerSchedulerService.scheduleTask(producerRecord);
                logger.debug("Initial CAPApplyCharging event received. dialogId = " + dialogId);
            } else {
                Random random = new Random(System.currentTimeMillis());
                int answerAfterSeconds = random.nextInt((10 - 5) + 1) + 5;

                InitialMessage initialMessage = new InitialMessage();
                initialMessage.setDialogId(dialogId);
                initialMessage.setChunkDurationInSeconds(nextCallPeriodDuration);
                initialMessage.setTotalCallDurationSeconds(capDialogAttachment.getCallTotalDuration());
                initialMessage.setAnswerAfterSeconds(answerAfterSeconds);

                ProducerRecord producerRecord = new ProducerRecord(SigtranInitializer.getConfiguration().getSchedulerTopic(),
                        UUID.randomUUID().toString(), objectMapper.writeValueAsString(initialMessage));
                producerRecord.headers().add("MESSAGE_TYPE", new byte[]{0});
                timerSchedulerService.scheduleTask(producerRecord);
                capDialogAttachment.setInitialAcrSent(true);
                logger.debug("Consequence CAPApplyCharging event received. dialogId = " + dialogId);
            }
            capDialogAttachment.setCallTotalDuration(0);
        } catch (Throwable t) {
            logger.error("Error occurred during handling CAPApplyCharging event. dialogId = " + dialogId);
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
        capDialogue.requestClose(Termination.BASIC);
        CallReleaseMessage callReleaseMessage = new CallReleaseMessage();
        callReleaseMessage.setDialogId(capDialogue.getDialogueId());
        ProducerRecord producerRecord = null;
        try {
            producerRecord = new ProducerRecord(SigtranInitializer.getConfiguration().getSchedulerTopic(),
                    UUID.randomUUID().toString(), objectMapper.writeValueAsString(callReleaseMessage));
            producerRecord.headers().add("MESSAGE_TYPE", new byte[]{2});
            timerSchedulerService.scheduleTask(producerRecord);
            logger.debug("CAPReleaseCall event received. dialogId = " + capDialogue.getDialogueId());
        } catch (IOException e) {
            logger.error("Error handling CAPReleaseCall event. dialogId = " + capDialogue.getDialogueId());
        }
    }


    @Override
    public void onCAPContinue(Short invokeID, CAPDialogue capDialogue) {
        //TODO implement timer to imitate ongoing call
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
            logger.error("Error occurred during handle CAPContinueSMS event. dialogId=" + capDialogue.getDialogueId(), e);
        }
    }


}
