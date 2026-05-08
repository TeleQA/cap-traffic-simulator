package azerconnect.az.simulator.service;

import azerconnect.az.simulator.client.SchedulerClient;
import azerconnect.az.simulator.config.Configuration;
import azerconnect.az.simulator.config.M3UAConfigurationProperties;
import azerconnect.az.simulator.config.SCCPConfigurationProperties;
import azerconnect.az.simulator.dto.CallRecord;
import azerconnect.az.simulator.enums.CallState;
import azerconnect.az.simulator.listener.SimulatorCapListener;
import azerconnect.az.simulator.utils.SmsReferenceGenerator;
import azrc.az.isup.enums.AddressPresentationRestricted;
import azrc.az.isup.enums.CodingStandard;
import azrc.az.isup.enums.InternationalNetworkNumberIndicator;
import azrc.az.isup.enums.NatureOfAddress;
import azrc.az.isup.enums.Screening;
import azrc.az.isup.parameters.CalledPartyNumber;
import azrc.az.isup.parameters.CallingPartyNumber;
import azrc.az.isup.parameters.LocationNumber;
import azrc.az.sigtran.Sigtran;
import azrc.az.sigtran.cap.CAPApplicationContexts;
import azrc.az.sigtran.cap.CAPDialogue;
import azrc.az.sigtran.cap.CAPDialogueV2;
import azrc.az.sigtran.cap.CAPDialogueV3;
import azrc.az.sigtran.cap.CAPDialogueV4;
import azrc.az.sigtran.cap.CAPStack;
import azrc.az.sigtran.cap.api.EventReportBCSMArg;
import azrc.az.sigtran.cap.callcontrol.general.ApplyChargingReportArg;
import azrc.az.sigtran.cap.callcontrol.general.CAMELCallResult;
import azrc.az.sigtran.cap.callcontrol.general.EventTypeBCSM;
import azrc.az.sigtran.cap.callcontrol.general.EventTypeSMS;
import azrc.az.sigtran.cap.callcontrol.v1.EventReportBCSMV1ArgImpl;
import azrc.az.sigtran.cap.callcontrol.v2.EventReportBCSMV2ArgImpl;
import azrc.az.sigtran.cap.callcontrol.v2.EventSpecificInformationBCSMImpl;
import azrc.az.sigtran.cap.callcontrol.v2.InitialDpArgImpl;
import azrc.az.sigtran.cap.callcontrol.v2.TimeDurationChargingResult;
import azrc.az.sigtran.cap.callcontrol.v3.EventReportBCSMV3ArgImpl;
import azrc.az.sigtran.cap.callcontrol.v4.EventReportBCSMV4ArgImpl;
import azrc.az.sigtran.cap.parameters.CalledPartyBCDNumber;
import azrc.az.sigtran.cap.parameters.CallReferenceNumber;
import azrc.az.sigtran.cap.parameters.DisconnectSpecificInfo;
import azrc.az.sigtran.cap.parameters.ITU.Q_850.Cause;
import azrc.az.sigtran.cap.parameters.LegType;
import azrc.az.sigtran.cap.parameters.MiscCallInfo;
import azrc.az.sigtran.cap.parameters.ReceivingSideID;
import azrc.az.sigtran.cap.parameters.SMSAddressString;
import azrc.az.sigtran.cap.parameters.ServiceKey;
import azrc.az.sigtran.cap.parameters.TimeAndTimeZone;
import azrc.az.sigtran.cap.parameters.TimeIfNoTariffSwitch;
import azrc.az.sigtran.cap.parameters.TimeInformation;
import azrc.az.sigtran.cap.smscontrol.v3.InitialDpSMSArgImpl;
import azrc.az.sigtran.map.parameters.AddressNature;
import azrc.az.sigtran.map.parameters.CGI;
import azrc.az.sigtran.map.parameters.CellGlobalIdOrServiceAreaIdFixedLength;
import azrc.az.sigtran.map.parameters.CellGlobalIdOrServiceAreaIdOrLAI;
import azrc.az.sigtran.map.parameters.ExtBasicServiceCode;
import azrc.az.sigtran.map.parameters.ExtTeleServiceCode;
import azrc.az.sigtran.map.parameters.IMSI;
import azrc.az.sigtran.map.parameters.ISDNAddressString;
import azrc.az.sigtran.map.parameters.NumberingPlan;
import azrc.az.sigtran.map.parameters.SubscriberState;
import azrc.az.sigtran.map.parameters.TeleServiceCodes;
import azrc.az.sigtran.map.parameters.location.information.LocationInformation;
import azrc.az.sigtran.sccp.address.SCCPAddress;
import azrc.az.sigtran.sccp.address.SubSystemNumber;
import azrc.az.sigtran.sccp.messages.MessageHandling;
import org.apache.log4j.Logger;
import org.codehaus.jackson.map.ObjectMapper;

import java.util.Calendar;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

public class GsmCamelService {

    private final ExecutorService executorService = Executors.newFixedThreadPool(20);
    private final static Logger logger = Logger.getLogger(GsmCamelService.class);
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final Random random = new Random(System.currentTimeMillis());

    private static GsmCamelService instance;
    private final Configuration configuration;
    private Sigtran sigtranStack;
    private CAPStack capStack;

    private final ConcurrentMap<String, Long> testIdToDialogId = new ConcurrentHashMap<>();

    private GsmCamelService() throws Exception {
        this.configuration = Configuration.getInstance();
        this.initialize();
    }

    public static GsmCamelService getInstance() throws Exception {
        synchronized (GsmCamelService.class) {
            if (instance == null) {
                instance = new GsmCamelService();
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
        capStack = sigtranStack.createCAPStack("CAP-Simulator", 0, 2000000,
                36000, SubSystemNumber.CAP, 36000, 5);

        SchedulerClient schedulerClient = new SchedulerClient(configuration);
        TimerSchedulerService timerSchedulerService = new TimerSchedulerService(schedulerClient);
        capStack.setCAPUser(new SimulatorCapListener(timerSchedulerService, this));

        CallConsumerService callConsumerService = new CallConsumerService(this, configuration);
        callConsumerService.start();

        TimerFireConsumer timerFireConsumer = new TimerFireConsumer(this, configuration);
        timerFireConsumer.start();

        HangupEventConsumer hangupEventConsumer = new HangupEventConsumer(this, configuration);
        hangupEventConsumer.start();

        Executors.newSingleThreadScheduledExecutor()
                .scheduleAtFixedRate(this::printActiveDialogs, 50, 50, TimeUnit.SECONDS);
    }

    private void printActiveDialogs() {
        logger.info("ActiveDialogs: " + capStack.getDialogues().keySet().stream()
                .map(Object::toString).collect(Collectors.joining("\n")));
    }

    public void initiateCall(CallRecord callRecord) {
        executorService.submit(() -> {
            try {
                if (!callRecord.isSmsRecord()) {
                    if (callRecord.isMtCall()) {
                        sendInitialDpMt(configuration.getCalledNodeAddress(),
                                configuration.getCallingNodeAddress(), callRecord);
                        logger.info("Sending initialDp MT call " + callRecord);
                    } else {
                        sendInitialDpMo(configuration.getCalledNodeAddress(),
                                configuration.getCallingNodeAddress(), callRecord);
                        logger.info("Sending initialDp MO call " + callRecord);
                    }
                } else {
                    sendInitialDpSms(configuration.getCalledNodeAddress(),
                            configuration.getCallingNodeAddress(), callRecord);
                    logger.info("Sending initialDp SMS " + callRecord);
                }
            } catch (Exception e) {
                logger.error("Error occurred during handle callRecord", e);
            }
        });
    }

    public void sendInitialDpMt(SCCPAddress calledNodeAddress, SCCPAddress callingNodeAddress, CallRecord callRecord) {
        try {
            CAPDialogueV2 capDialogueV2 = (CAPDialogueV2) capStack.getCAPDialogueFactory()
                    .createCAPDialogue(CAPApplicationContexts.CAP_V2_GSMSSF_TO_GSMSCF_AC,
                            calledNodeAddress, callingNodeAddress, null, null,
                            MessageHandling.NO_SPECIAL_OPTIONS, true);

            InitialDpArgImpl initialDpArg = new InitialDpArgImpl();
            initialDpArg.setServiceKey(new ServiceKey(callRecord.getServiceKey()));
            initialDpArg.setCalledPartyNumber(
                    new CalledPartyNumber(NatureOfAddress.INTERNATIONAL_NUMBER,
                            InternationalNetworkNumberIndicator.ROUTING_TO_INTERNAL_NETWORK_NUMBER_ALLOWED,
                            azrc.az.isup.enums.NumberingPlan.ISDN, callRecord.getCalledParty()));
            initialDpArg.setSubscriberState(SubscriberState.createAssumedIdle());
            initialDpArg.setCallingPartyNumber(
                    new CallingPartyNumber(NatureOfAddress.INTERNATIONAL_NUMBER, true,
                            azrc.az.isup.enums.NumberingPlan.ISDN, AddressPresentationRestricted.PRESENTATION_ALLOWED,
                            Screening.NETWORK_PROVIDED, callRecord.getCallingParty()));
            initialDpArg.setiPSSPCapabilities(0);
            initialDpArg.setBearerCapability(new byte[]{(byte) 0x80, (byte) 0x03, (byte) 0x80, (byte) 0x90, (byte) 0xa3});
            initialDpArg.setEventTypeBCSM(EventTypeBCSM.TERM_ATTEMPT_AUTHORIZED);
            initialDpArg.setImsi(new IMSI(callRecord.getImsi()));
            initialDpArg.setLocationNumber(new LocationNumber(NatureOfAddress.INTERNATIONAL_NUMBER, false,
                    azrc.az.isup.enums.NumberingPlan.ISDN, AddressPresentationRestricted.PRESENTATION_ALLOWED,
                    Screening.NETWORK_PROVIDED, callRecord.getVlrAddress()));

            LocationInformation locationInformation = new LocationInformation();
            locationInformation.setAgeOfLocationInformation(0);
            locationInformation.setVlrNumber(new ISDNAddressString(AddressNature.INTERNATIONAL_NUMBER,
                    NumberingPlan.ISDN, callRecord.getVlrAddress()));
            initialDpArg.setLocationInformation(locationInformation);

            ExtBasicServiceCode extBasicServiceCode = new ExtBasicServiceCode();
            extBasicServiceCode.setExtTeleService(new ExtTeleServiceCode(TeleServiceCodes.TELEPHONY));
            initialDpArg.setExtBasicServiceCode(extBasicServiceCode);
            initialDpArg.setCallReferenceNumber(new CallReferenceNumber(random.nextInt(Integer.SIZE - 1)));

            initialDpArg.setMscAddress(new ISDNAddressString(AddressNature.INTERNATIONAL_NUMBER,
                    NumberingPlan.ISDN, configuration.getLocalGt()));
            initialDpArg.setEventTime(new TimeAndTimeZone(Calendar.getInstance()));

            callRecord.setMtCall(true);
            callRecord.setRequestTime(System.currentTimeMillis());
            capDialogueV2.attach(callRecord);
            capDialogueV2.sendCAPInitialDp(initialDpArg);
            capDialogueV2.requestDelimiter();
            registerTestId(callRecord, capDialogueV2.getDialogueId());
            logger.debug("Call Event sent dialogId = " + capDialogueV2.getDialogueId() + " subscriber =" + callRecord);
        } catch (Exception e) {
            logger.error("Error occurred during initializing VOICE Initial DP. SimulationData = " + callRecord, e);
        }
    }

    public void sendInitialDpMo(SCCPAddress calledNodeAddress, SCCPAddress callingNodeAddress, CallRecord callRecord) {
        try {
            CAPDialogueV2 capDialogueV2 = (CAPDialogueV2) capStack.getCAPDialogueFactory()
                    .createCAPDialogue(CAPApplicationContexts.CAP_V2_GSMSSF_TO_GSMSCF_AC,
                            calledNodeAddress, callingNodeAddress, null, null,
                            MessageHandling.NO_SPECIAL_OPTIONS, true);

            InitialDpArgImpl initialDpArg = new InitialDpArgImpl();
            initialDpArg.setServiceKey(new ServiceKey(callRecord.getServiceKey()));
            initialDpArg.setCallingPartyNumber(
                    new CallingPartyNumber(NatureOfAddress.INTERNATIONAL_NUMBER, true,
                            azrc.az.isup.enums.NumberingPlan.ISDN, AddressPresentationRestricted.PRESENTATION_ALLOWED,
                            Screening.NETWORK_PROVIDED, callRecord.getCallingParty()));
            initialDpArg.setLocationNumber(new LocationNumber(NatureOfAddress.INTERNATIONAL_NUMBER, false,
                    azrc.az.isup.enums.NumberingPlan.ISDN, AddressPresentationRestricted.PRESENTATION_ALLOWED,
                    Screening.NETWORK_PROVIDED, callRecord.getVlrAddress()));
            initialDpArg.setBearerCapability(new byte[]{(byte) 0x80, (byte) 0x03, (byte) 0x80, (byte) 0x90, (byte) 0xa3});
            initialDpArg.setEventTypeBCSM(EventTypeBCSM.COLLECT_INFO);
            initialDpArg.setImsi(new IMSI(callRecord.getImsi()));

            LocationInformation locationInformation = new LocationInformation();
            locationInformation.setAgeOfLocationInformation(0);
            locationInformation.setVlrNumber(new ISDNAddressString(AddressNature.INTERNATIONAL_NUMBER,
                    NumberingPlan.ISDN, callRecord.getVlrAddress()));
            CellGlobalIdOrServiceAreaIdFixedLength cgiFixed =
                    new CellGlobalIdOrServiceAreaIdFixedLength(new CGI(configuration.getMcc(),
                            configuration.getMnc(), callRecord.getLac(), callRecord.getCellId()));
            locationInformation.setCellGlobalIdOrServiceAreaIdOrLAI(
                    new CellGlobalIdOrServiceAreaIdOrLAI(cgiFixed));
            initialDpArg.setLocationInformation(locationInformation);

            ExtBasicServiceCode extBasicServiceCode = new ExtBasicServiceCode();
            extBasicServiceCode.setExtTeleService(new ExtTeleServiceCode(TeleServiceCodes.TELEPHONY));
            initialDpArg.setExtBasicServiceCode(extBasicServiceCode);
            initialDpArg.setCallReferenceNumber(new CallReferenceNumber(random.nextInt(Integer.SIZE - 1)));
            initialDpArg.setMscAddress(new ISDNAddressString(AddressNature.INTERNATIONAL_NUMBER,
                    NumberingPlan.ISDN, callRecord.getMscNumber()));

            CalledPartyBCDNumber.TypeOfNumber typeOfNumber = CalledPartyBCDNumber.TypeOfNumber.INTERNATIONAL_NUMBER;
            if (callRecord.getCalledParty().length() < 12) {
                typeOfNumber = CalledPartyBCDNumber.TypeOfNumber.UNKNOWN;
            }

            CalledPartyBCDNumber calledPartyBCDNumber = new CalledPartyBCDNumber(typeOfNumber,
                    CalledPartyBCDNumber.NumberingPlanIdentification.ISDN_TELEPHONY, callRecord.getCalledParty());
            initialDpArg.setCalledPartyBCDNumber(calledPartyBCDNumber);
            initialDpArg.setEventTime(new TimeAndTimeZone(Calendar.getInstance()));

            callRecord.setMtCall(false);
            callRecord.setRequestTime(System.currentTimeMillis());
            capDialogueV2.attach(callRecord);
            capDialogueV2.sendCAPInitialDp(initialDpArg);
            capDialogueV2.requestDelimiter();
            registerTestId(callRecord, capDialogueV2.getDialogueId());
            logger.debug("Call Event sent dialogId = " + capDialogueV2.getDialogueId() + " subscriber = " + callRecord);
        } catch (Exception e) {
            logger.error("Error occurred during initializing VOICE Initial DP. SimulationData = " + callRecord, e);
        }
    }

    public void sendInitialDpSms(SCCPAddress calledNodeAddress, SCCPAddress callingNodeAddress, CallRecord callRecord) {
        try {
            CAPDialogueV3 capDialogueV3 = (CAPDialogueV3) capStack.getCAPDialogueFactory()
                    .createCAPDialogue(CAPApplicationContexts.CAP_V3_SMS_AC, calledNodeAddress,
                            callingNodeAddress, null, null,
                            MessageHandling.RETURN_MESSAGE_ON_ERROR, true);

            InitialDpSMSArgImpl initialDpSMSArg = new InitialDpSMSArgImpl(new ServiceKey(callRecord.getServiceKey()));

            CalledPartyBCDNumber.TypeOfNumber typeOfNumber = CalledPartyBCDNumber.TypeOfNumber.INTERNATIONAL_NUMBER;
            if (callRecord.getCalledParty().length() <= 12) {
                typeOfNumber = CalledPartyBCDNumber.TypeOfNumber.UNKNOWN;
            }

            initialDpSMSArg.setDestinationSubscriberNumber(new CalledPartyBCDNumber(typeOfNumber,
                    CalledPartyBCDNumber.NumberingPlanIdentification.ISDN_TELEPHONY, callRecord.getCalledParty()));
            initialDpSMSArg.setCallingPartyNumber(new SMSAddressString(AddressNature.INTERNATIONAL_NUMBER,
                    NumberingPlan.ISDN, callRecord.getCallingParty()));
            initialDpSMSArg.setEventTypeSMS(EventTypeSMS.SMS_COLLECT_INFO);

            if (callRecord.getImsi() != null && !callRecord.getImsi().isEmpty()) {
                initialDpSMSArg.setImsi(new IMSI(callRecord.getImsi()));
            }

            LocationInformation locationInformation = new LocationInformation();
            locationInformation.setVlrNumber(new ISDNAddressString(AddressNature.INTERNATIONAL_NUMBER,
                    NumberingPlan.ISDN, callRecord.getVlrAddress()));
            CellGlobalIdOrServiceAreaIdFixedLength cgiFixed =
                    new CellGlobalIdOrServiceAreaIdFixedLength(new CGI(configuration.getMcc(),
                            configuration.getMnc(), callRecord.getLac(), callRecord.getCellId()));
            locationInformation.setCellGlobalIdOrServiceAreaIdOrLAI(
                    new CellGlobalIdOrServiceAreaIdOrLAI(cgiFixed));
            initialDpSMSArg.setLocationInformationMSC(locationInformation);
            initialDpSMSArg.setSmscAddress(new ISDNAddressString(1, 1, configuration.getSmscAddress()));
            initialDpSMSArg.setTimeAndTimeZone(new TimeAndTimeZone(Calendar.getInstance()));
            initialDpSMSArg.settPShortMessageSpecificInfo((byte) 0x01);
            initialDpSMSArg.settPProtocolIdentifier((byte) 0x01);
            initialDpSMSArg.settPDataCodingScheme((byte) 0x00);
            initialDpSMSArg.setSmsReferenceNumber(new byte[]{(byte) SmsReferenceGenerator.INSTANCE.getNext()});
            initialDpSMSArg.setMscAddress(new ISDNAddressString(1, 1, callRecord.getMscNumber()));
            capDialogueV3.sendCAPInitialDpSMS(initialDpSMSArg);
            capDialogueV3.requestDelimiter();
            logger.debug("SMS Event sent dialogId = " + capDialogueV3.getDialogueId() + " subscriber = " + callRecord);
        } catch (Exception e) {
            logger.error("Error occurred during initializing SMS Initial DP. SimulationData = " + callRecord, e);
        }
    }

    public void sendOAnswerBCSMEvent(Long dialogId) {
        CAPDialogue dialogue = capStack.getCAPProvider().getDialogue(dialogId);
        CallRecord callRecord = (CallRecord) dialogue.getAttachment();

        EventReportBCSMArg answerErb = prepareOAnswerEvent(dialogue.getCapApplicationContext());
        try {
            switch (dialogue.getCapApplicationContext().getVersion()) {
                case 2:
                    ((CAPDialogueV2) dialogue).sendCAPEventReportBCSM((EventReportBCSMV2ArgImpl) answerErb);
                    break;
                case 3:
                    ((CAPDialogueV3) dialogue).sendCAPEventReportBCSM((EventReportBCSMV3ArgImpl) answerErb);
                    break;
                case 4:
                    ((CAPDialogueV4) dialogue).sendCAPEventReportBCSM((EventReportBCSMV4ArgImpl) answerErb);
                    break;
            }
            callRecord.setCallState(CallState.ANSWERED);
            callRecord.setChunkUsageStartTime(System.currentTimeMillis());
            dialogue.requestDelimiter();
            logger.debug("Call answered. dialogId = " + dialogId);
        } catch (Exception e) {
            logger.error("Error occurred during send OAnswer BCSMEvent. DialogId = " + dialogId, e);
        }
    }

    public void sendTAnswerBCSMEvent(Long dialogId) {
        CAPDialogue dialogue = capStack.getCAPProvider().getDialogue(dialogId);
        CallRecord callRecord = (CallRecord) dialogue.getAttachment();
        EventReportBCSMArg answerErb = prepareTAnswerEvent(dialogue.getCapApplicationContext());
        try {
            switch (dialogue.getCapApplicationContext().getVersion()) {
                case 2:
                    ((CAPDialogueV2) dialogue).sendCAPEventReportBCSM((EventReportBCSMV2ArgImpl) answerErb);
                    break;
                case 3:
                    ((CAPDialogueV3) dialogue).sendCAPEventReportBCSM((EventReportBCSMV3ArgImpl) answerErb);
                    break;
                case 4:
                    ((CAPDialogueV4) dialogue).sendCAPEventReportBCSM((EventReportBCSMV4ArgImpl) answerErb);
                    break;
            }
            callRecord.setCallState(CallState.ANSWERED);
            callRecord.setChunkUsageStartTime(System.currentTimeMillis());
            dialogue.requestDelimiter();
            logger.debug("Call answered. dialogId = " + dialogId);
        } catch (Exception e) {
            logger.error("Error occurred during send TAnswer BCSMEvent. DialogId = " + dialogId, e);
        }
    }

    private EventReportBCSMArg prepareTAnswerEvent(CAPApplicationContexts ctx) {
        return prepareAnswerEvent(EventTypeBCSM.T_ANSWER, LegType.LEG1, ctx);
    }

    private EventReportBCSMArg prepareOAnswerEvent(CAPApplicationContexts ctx) {
        return prepareAnswerEvent(EventTypeBCSM.O_ANSWER, LegType.LEG2, ctx);
    }

    private EventReportBCSMArg prepareAnswerEvent(EventTypeBCSM event, LegType legType, CAPApplicationContexts ctx) {
        EventReportBCSMArg arg;
        switch (ctx.getVersion()) {
            case 1:
                arg = new EventReportBCSMV1ArgImpl(event);
                break;
            case 3:
                arg = new EventReportBCSMV3ArgImpl(event);
                break;
            case 4:
                arg = new EventReportBCSMV4ArgImpl(event);
                break;
            case 2:
            default:
                arg = new EventReportBCSMV2ArgImpl(event);
                break;
        }
        arg.setLegId(new ReceivingSideID(legType));
        arg.setMiscCallInfo(new MiscCallInfo(MiscCallInfo.MessageType.REQUEST));
        return arg;
    }

    public void applyChargingReport(long dialogueId) {
        try {
            CAPDialogueV2 dialogue = (CAPDialogueV2) capStack.getCAPProvider().getDialogue(dialogueId);
            if (dialogue == null) {
                logger.error("No active CAP Dialogue found " + dialogueId);
                return;
            }
            try {
                CallRecord callRecord = (CallRecord) dialogue.getAttachment();
                int usage = (int) (System.currentTimeMillis() - callRecord.getChunkUsageStartTime()) / 100;
                ApplyChargingReportArg applyChargingReportArg = prepareApplyChargingReport(usage, true);
                dialogue.sendCAPApplyChargingReport(applyChargingReportArg);
                callRecord.setRequestTime(System.currentTimeMillis());
                dialogue.requestDelimiter();
                logger.debug("Granted call chunk exited. Requesting next chunk from OCS dialogId = " + dialogueId);
            } catch (Exception e) {
                logger.error("Error occurred while send ACR " + dialogue, e);
            }
        } catch (Throwable t) {
            logger.error("Unexpected error in applyChargingReport. dialogId = " + dialogueId, t);
        }
    }

    private ApplyChargingReportArg prepareApplyChargingReport(int duration, boolean activeLeg) {
        ReceivingSideID receivingSideID = new ReceivingSideID(LegType.LEG1);
        TimeIfNoTariffSwitch timeIfNoTariffSwitch = new TimeIfNoTariffSwitch(duration);
        TimeInformation timeInformation = new TimeInformation(timeIfNoTariffSwitch);
        TimeDurationChargingResult timeDurationChargingResult =
                new TimeDurationChargingResult(receivingSideID, timeInformation);
        timeDurationChargingResult.setLegActive(activeLeg);
        CAMELCallResult camelCallResult = new CAMELCallResult(timeDurationChargingResult);
        return new ApplyChargingReportArg(camelCallResult);
    }

    public void applyChargingLastReport(long dialogueId) {
        // Call dialogues are V2 in this simulator (SMS uses V3 but does not enter the ACR/disconnect flow).
        CAPDialogueV2 dialogue = (CAPDialogueV2) capStack.getCAPProvider().getDialogue(dialogueId);
        if (dialogue == null) {
            logger.error("No active CAP Dialogue found for last ACR. dialogId = " + dialogueId);
            return;
        }
        CallRecord callRecord = (CallRecord) dialogue.getAttachment();
        int totalUsage = (int) (System.currentTimeMillis() - callRecord.getCallStartTime()) / 100;
        EventReportBCSMV2ArgImpl disconnectErb = prepareDisconnectEventReportBCSM(callRecord.isMtCall());
        ApplyChargingReportArg applyChargingReportArg = prepareApplyChargingReport(totalUsage, false);
        try {
            dialogue.sendCAPApplyChargingReport(applyChargingReportArg);
            dialogue.sendCAPEventReportBCSM(disconnectErb);
            dialogue.requestDelimiter();
            logger.debug("Call finished. dialogId = " + dialogueId);
        } catch (Exception e) {
            logger.error("Error occurred while sending ODisconnect event to SCF. " + dialogue.getDialogueId(), e);
        }
    }

    private EventReportBCSMV2ArgImpl prepareDisconnectEventReportBCSM(boolean isMtCall) {
        EventTypeBCSM disconnectEvent = isMtCall ? EventTypeBCSM.T_DISCONNECT : EventTypeBCSM.O_DISCONNECT;

        EventReportBCSMV2ArgImpl eventReportBCSMArg = new EventReportBCSMV2ArgImpl(disconnectEvent);
        eventReportBCSMArg.setLegId(new ReceivingSideID(LegType.LEG1));

        Cause cause = new Cause();
        cause.setLocation(Cause.Location.U);
        cause.setCodingStandard(CodingStandard.CCITT);
        cause.setCauseValue(Cause.CauseValue.NORMAL_CALL_CLEARING);

        DisconnectSpecificInfo disconnectSpecificInfo = new DisconnectSpecificInfo(cause);
        EventSpecificInformationBCSMImpl esiBcsm = isMtCall
                ? EventSpecificInformationBCSMImpl.createTDisconnectSpecificInfo(disconnectSpecificInfo)
                : EventSpecificInformationBCSMImpl.createODisconnectSpecificInf(disconnectSpecificInfo);
        eventReportBCSMArg.setEventSpecificInformationBCSM(esiBcsm);

        eventReportBCSMArg.setMiscCallInfo(new MiscCallInfo(MiscCallInfo.MessageType.REQUEST));
        return eventReportBCSMArg;
    }

    public void sendAnswer(Long dialogId) {
        CAPDialogue dialogue = capStack.getCAPProvider().getDialogue(dialogId);
        CallRecord callRecord = (CallRecord) dialogue.getAttachment();
        callRecord.setChunkUsageStartTime(System.currentTimeMillis());
        callRecord.setCallState(CallState.ANSWERED);
        callRecord.setCallStartTime(System.currentTimeMillis());
        if (callRecord.isMtCall() && callRecord.isTAnswerRequested()) {
            sendTAnswerBCSMEvent(dialogId);
        } else if (!callRecord.isMtCall() && callRecord.isOAnswerRequested()) {
            sendOAnswerBCSMEvent(dialogId);
        }
    }

    private void registerTestId(CallRecord callRecord, long dialogId) {
        if (callRecord.getTestId() != null && !callRecord.getTestId().isEmpty()) {
            testIdToDialogId.put(callRecord.getTestId(), dialogId);
        }
    }

    public void unregisterTestId(String testId) {
        if (testId != null) {
            testIdToDialogId.remove(testId);
        }
    }

    public void onHangup(String testId, String reason) {
        Long dialogId = testIdToDialogId.remove(testId);
        if (dialogId == null) {
            logger.warn("Hangup for unknown testId=" + testId + " reason=" + reason);
            return;
        }
        logger.info("Hangup received testId=" + testId + " dialogId=" + dialogId + " reason=" + reason);
        applyChargingLastReport(dialogId);
    }
}
