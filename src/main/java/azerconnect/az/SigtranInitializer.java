package azerconnect.az;

import azerconnect.az.model.CAPDialogAttachment;
import azerconnect.az.model.SubscriberRecord;
import azerconnect.az.model.serialization.SubscriberRecordDeserializer;
import azerconnect.az.model.serialization.SubscriberRecordSerializer;
import azerconnect.az.scp.ScpSimulatorListener;
import azerconnect.az.service.TimerSchedulerService;
import azerconnect.az.utils.SmsReferenceGenerator;
import dev.ocean.isup.enums.AddressPresentationRestricted;
import dev.ocean.isup.enums.CallingPartysCategory;
import dev.ocean.isup.enums.Screening;
import dev.ocean.isup.parameters.CallingPartyNumber;
import dev.ocean.isup.parameters.LocationNumber;
import dev.ocean.sigtran.Sigtran;
import dev.ocean.sigtran.cap.CAPApplicationContexts;
import dev.ocean.sigtran.cap.CAPDialogueV2;
import dev.ocean.sigtran.cap.CAPDialogueV3;
import dev.ocean.sigtran.cap.CAPStackImpl;
import dev.ocean.sigtran.cap.callcontrol.general.EventTypeBCSM;
import dev.ocean.sigtran.cap.callcontrol.general.EventTypeSMS;
import dev.ocean.sigtran.cap.callcontrol.v2.InitialDpArgExtension;
import dev.ocean.sigtran.cap.callcontrol.v2.InitialDpArgImpl;
import dev.ocean.sigtran.cap.parameters.CalledPartyBCDNumber;
import dev.ocean.sigtran.cap.parameters.SMSAddressString;
import dev.ocean.sigtran.cap.parameters.ServiceKey;
import dev.ocean.sigtran.cap.parameters.TimeAndTimeZone;
import dev.ocean.sigtran.cap.smscontrol.v3.InitialDpSMSArgImpl;
import dev.ocean.sigtran.map.parameters.*;
import dev.ocean.sigtran.map.parameters.location.information.LocationInformation;
import dev.ocean.sigtran.sccp.address.NatureOfAddress;
import dev.ocean.sigtran.sccp.address.RoutingIndicator;
import dev.ocean.sigtran.sccp.address.SCCPAddress;
import dev.ocean.sigtran.sccp.address.SubSystemNumber;
import dev.ocean.sigtran.sccp.general.NumberingPlan;
import dev.ocean.sigtran.sccp.globaltitle.GT0100;
import dev.ocean.sigtran.sccp.messages.MessageHandling;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.log4j.Logger;
import org.apache.log4j.MDC;
import org.apache.log4j.PropertyConfigurator;
import org.codehaus.jackson.map.ObjectMapper;
import org.mobicents.protocols.asn.AsnInputStream;

import javax.xml.bind.DatatypeConverter;
import java.io.File;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.*;
import java.util.concurrent.Executors;

public class SigtranInitializer {

    private final static Logger logger = Logger.getLogger(SigtranInitializer.class);
    private final Random random = new Random(System.currentTimeMillis());
    private CAPStackImpl capStack;
    private Sigtran sigtranStack;
    private static Configuration configuration;
    private final ObjectMapper objectMapper = new ObjectMapper();


    public static Configuration getConfiguration() {
        return configuration;
    }

    public void initialize() throws Exception {
        configuration = objectMapper.readValue(new File("application.json"), Configuration.class);

        PropertyConfigurator.configure("log4j.properties");
        if (configuration.getMode().equalsIgnoreCase("msc")) {

            sigtranStack = Sigtran.getInstance();
            capStack = sigtranStack.createCAPStack("CAP-Simulator", 0, 2000000,
                    36000, SubSystemNumber.CAP, 36000, 5);

            TimerSchedulerService timerSchedulerService = new TimerSchedulerService(capStack);
            capStack.setCAPUser(new SimulatorCapListener(timerSchedulerService));


            initSubscriberRecordTopicConsumer(configuration.getLocalGt(), configuration.getRemoteGt());

        } else if (configuration.getMode().equalsIgnoreCase("scp")) {
            sigtranStack = Sigtran.getInstance();
            capStack = sigtranStack.createCAPStack("SCP-Simulator", 0, 2000000,
                    36000, SubSystemNumber.CAP, 36000, 5);
            capStack.setCAPUser(new ScpSimulatorListener());
        }
    }


    private void initSubscriberRecordTopicConsumer(String localGt, String remoteGt) {
        Properties kafkaProperties = new Properties();
        kafkaProperties.put("bootstrap.servers", configuration.getBootstrapServer());
        kafkaProperties.put("key.serializer", StringSerializer.class.getName());
        kafkaProperties.put("value.serializer", SubscriberRecordSerializer.class.getName());
        kafkaProperties.put("key.deserializer", StringDeserializer.class.getName());
        kafkaProperties.put("value.deserializer", SubscriberRecordDeserializer.class.getName());
        kafkaProperties.put("group.id", "subscs");


        GT0100 calledNodeGt = new GT0100(0, NumberingPlan.ISDN_TELEPHONY, NatureOfAddress.INTERNATIONAL_NUMBER, remoteGt);
        SCCPAddress calledNodeAddress = new SCCPAddress(RoutingIndicator.ROUTE_ON_GT, null, calledNodeGt, SubSystemNumber.CAP);

        GT0100 callingNodeGt = new GT0100(0, NumberingPlan.ISDN_TELEPHONY, NatureOfAddress.INTERNATIONAL_NUMBER, localGt);
        SCCPAddress callingNodeAddress = new SCCPAddress(RoutingIndicator.ROUTE_ON_GT, null, callingNodeGt, SubSystemNumber.CAP);

        //Separate thread for consuming messages from kafka and sending initial dp
        Executors.newSingleThreadExecutor().submit(() -> {

            KafkaConsumer<String, SubscriberRecord> kafkaConsumer = new KafkaConsumer(kafkaProperties);

            kafkaConsumer.subscribe(List.of(configuration.getSubscriberTopic()));
            while (!Thread.currentThread().isInterrupted()) {
                ConsumerRecords<String, SubscriberRecord> records = kafkaConsumer.poll(Duration.of(10, ChronoUnit.MILLIS));
                for (ConsumerRecord consumerRecord : records) {
                    SubscriberRecord subscriberRecord = (SubscriberRecord) consumerRecord.value();
                    if (subscriberRecord.getServiceKey() == configuration.getCallServiceKey() ||
                            subscriberRecord.getServiceKey() == configuration.getRoamingServiceKey()) {
                        if (subscriberRecord.isMtCall()) {
                            sendInitialDpMt(calledNodeAddress, callingNodeAddress, subscriberRecord);
                        } else {
                            sendInitialDpMo(calledNodeAddress, callingNodeAddress, subscriberRecord);
                        }
                    } else if (subscriberRecord.getServiceKey() == configuration.getSmsServiceKey()) {
                        sendInitialDpSms(calledNodeAddress, callingNodeAddress, subscriberRecord);
                    } else {
                        logger.warn("Unknown service key received " + subscriberRecord.getServiceKey());
                    }
                }
            }
        });
    }

    private void sendInitialDpSms(SCCPAddress calledNodeAddress, SCCPAddress callingNodeAddress, SubscriberRecord subscriberRecord) {
        try {
            CAPDialogueV3 capDialogueV3 = (CAPDialogueV3) capStack.getCAPDialogueFactory()
                    .createCAPDialogue(CAPApplicationContexts.CAP_V3_SMS_AC, calledNodeAddress,
                            callingNodeAddress, null, null,
                            MessageHandling.RETURN_MESSAGE_ON_ERROR, true);
            InitialDpSMSArgImpl initialDpSMSArg = new InitialDpSMSArgImpl(new ServiceKey(subscriberRecord.getServiceKey()));
            initialDpSMSArg.setDestinationSubscriberNumber(new CalledPartyBCDNumber(CalledPartyBCDNumber.TypeOfNumber.INTERNATIONAL_NUMBER,
                    CalledPartyBCDNumber.NumberingPlanIdentification.ISDN_TELEPHONY, subscriberRecord.getCalledParty()));
            initialDpSMSArg.setCallingPartyNumber(new SMSAddressString(AddressNature.INTERNATIONAL_NUMBER,
                    dev.ocean.sigtran.map.parameters.NumberingPlan.ISDN, subscriberRecord.getCallingParty()));
            initialDpSMSArg.setEventTypeSMS(EventTypeSMS.SMS_COLLECT_INFO);

            initialDpSMSArg.setImsi(new IMSI(subscriberRecord.getImsi()));

            LocationInformation locationInformation = new LocationInformation();
            locationInformation.setVlrNumber(new ISDNAddressString(AddressNature.INTERNATIONAL_NUMBER,
                    dev.ocean.sigtran.map.parameters.NumberingPlan.ISDN, subscriberRecord.getVlrAddress()));
            CellGlobalIdOrServiceAreaIdFixedLength cellGlobalIdOrServiceAreaIdFixedLength
                    = new CellGlobalIdOrServiceAreaIdFixedLength(new CGI(configuration.getMcc(),
                    configuration.getMnc(), subscriberRecord.getLac(), subscriberRecord.getCellId()));
            locationInformation.setCellGlobalIdOrServiceAreaIdOrLAI(
                    new CellGlobalIdOrServiceAreaIdOrLAI(cellGlobalIdOrServiceAreaIdFixedLength));
            initialDpSMSArg.setLocationInformationMSC(locationInformation);
            initialDpSMSArg.setSmscAddress(new ISDNAddressString(1, 1, configuration.getSmscAddress()));
            initialDpSMSArg.setTimeAndTimeZone(new TimeAndTimeZone(Calendar.getInstance()));
            initialDpSMSArg.settPShortMessageSpecificInfo((byte) 0x01);
            initialDpSMSArg.settPProtocolIdentifier((byte) 0x01);
            initialDpSMSArg.settPDataCodingScheme((byte) 0x00);
            initialDpSMSArg.setSmsReferenceNumber(new byte[]{(byte) SmsReferenceGenerator.INSTANCE.getNext()});
            initialDpSMSArg.setMscAddress(new ISDNAddressString(1, 1, subscriberRecord.getMscNumber()));
            capDialogueV3.sendCAPInitialDpSMS(initialDpSMSArg);
            capDialogueV3.requestDelimiter();
            logger.debug("SMS Event sent dialogId = " + capDialogueV3.getDialogueId() + " subscriber = " + subscriberRecord);
        } catch (Exception e) {
            logger.error("Error occurred during initializing SMS Initial DP.SimulationData=" + subscriberRecord, e);
        }

    }

    private void sendInitialDpMt(SCCPAddress calledNodeAddress, SCCPAddress callingNodeAddress, SubscriberRecord subscriberRecord) {
        try {
            CAPDialogueV2 capDialogueV2 = (CAPDialogueV2) capStack.getCAPDialogueFactory()
                    .createCAPDialogue(CAPApplicationContexts.CAP_V2_GSMSSF_TO_GSMSCF_AC,
                            calledNodeAddress, callingNodeAddress, null,
                            null, MessageHandling.NO_SPECIAL_OPTIONS, true);

            InitialDpArgImpl initialDpArg = new InitialDpArgImpl();

            //Service Key
            initialDpArg.setServiceKey(new ServiceKey(subscriberRecord.getServiceKey()));

            //Called Party Number
            initialDpArg.setCalledPartyBCDNumber(
                    new CalledPartyBCDNumber(CalledPartyBCDNumber.TypeOfNumber.INTERNATIONAL_NUMBER,
                            CalledPartyBCDNumber.NumberingPlanIdentification.ISDN_TELEPHONY,
                            subscriberRecord.getCalledParty()));

            initialDpArg.setSubscriberState(SubscriberState.createAssumedIdle());

            //Calling Party Number
            initialDpArg.setCallingPartyNumber(
                    new CallingPartyNumber(dev.ocean.isup.enums.NatureOfAddress.INTERNATIONAL_NUMBER, true,
                            dev.ocean.isup.enums.NumberingPlan.ISDN, AddressPresentationRestricted.PRESENTATION_ALLOWED,
                            Screening.NETWORK_PROVIDED, subscriberRecord.getCallingParty()));

            //Calling Party Category
            initialDpArg.setCallingPartysCategory(CallingPartysCategory.ORDINARY_CALLING_SUBSCRIBER);
            initialDpArg.setiPSSPCapabilities(0);
            initialDpArg.setBearerCapability(new byte[]{(byte) 0x80, (byte) 0x03, (byte) 0x80, (byte) 0x90, (byte) 0xa3});
            initialDpArg.setEventTypeBCSM(EventTypeBCSM.TERM_ATTEMPT_AUTHORIZED);
            initialDpArg.setImsi(new IMSI(subscriberRecord.getImsi()));
            //Location Number (VLR Number)
            initialDpArg.setLocationNumber(new LocationNumber(dev.ocean.isup.enums.NatureOfAddress.INTERNATIONAL_NUMBER,
                    false, dev.ocean.isup.enums.NumberingPlan.ISDN,
                    AddressPresentationRestricted.PRESENTATION_ALLOWED, Screening.NETWORK_PROVIDED,
                    subscriberRecord.getVlrAddress()));

            //Location Information
            LocationInformation locationInformation = new LocationInformation();
            locationInformation.setAgeOfLocationInformation(0);
            locationInformation.setVlrNumber(new ISDNAddressString(AddressNature.INTERNATIONAL_NUMBER,
                    dev.ocean.sigtran.map.parameters.NumberingPlan.ISDN, configuration.getLocalGt()));
            initialDpArg.setLocationInformation(locationInformation);

            //Basic Service Code
            ExtBasicServiceCode extBasicServiceCode = new ExtBasicServiceCode();
            extBasicServiceCode.setExtTeleService(new ExtTeleServiceCode(TeleServiceCodes.TELEPHONY));
            initialDpArg.setExtBasicServiceCode(extBasicServiceCode);
            initialDpArg.setCallReferenceNumber(new CallReferenceNumber(random.nextInt(Integer.SIZE - 1)));

            initialDpArg.setMscAddress(
                    new ISDNAddressString(AddressNature.INTERNATIONAL_NUMBER,
                            dev.ocean.sigtran.map.parameters.NumberingPlan.ISDN,
                            configuration.getLocalGt()));

            initialDpArg.setEventTime(new TimeAndTimeZone(Calendar.getInstance()));

            CAPDialogAttachment capDialogAttachment = new CAPDialogAttachment();
            capDialogAttachment.setCallTotalDuration(subscriberRecord.getCallDuration());
            capDialogAttachment.setMtCall(true);

            capDialogueV2.attach(capDialogAttachment);
            capDialogueV2.sendCAPInitialDp(initialDpArg);
            capDialogueV2.requestDelimiter();
            logger.debug("Call Event sent dialogId = " + capDialogueV2.getDialogueId() + " subscriber =" + subscriberRecord);
        } catch (Exception e) {
            logger.error("Error occurred during initializing VOICE Initial DP.SimulationData = " + subscriberRecord, e);
        }
    }

    private void sendInitialDpMo(SCCPAddress calledNodeAddress, SCCPAddress callingNodeAddress, SubscriberRecord subscriberRecord) {
        try {
            CAPDialogueV2 capDialogueV2 = (CAPDialogueV2) capStack.getCAPDialogueFactory()
                    .createCAPDialogue(CAPApplicationContexts.CAP_V2_GSMSSF_TO_GSMSCF_AC,
                            calledNodeAddress, callingNodeAddress, null,
                            null, MessageHandling.NO_SPECIAL_OPTIONS, true);

            InitialDpArgImpl initialDpArg = new InitialDpArgImpl();
            initialDpArg.setServiceKey(new ServiceKey(subscriberRecord.getServiceKey()));
            initialDpArg.setCallingPartyNumber(
                    new CallingPartyNumber(dev.ocean.isup.enums.NatureOfAddress.INTERNATIONAL_NUMBER, true,
                            dev.ocean.isup.enums.NumberingPlan.ISDN, AddressPresentationRestricted.PRESENTATION_ALLOWED,
                            Screening.NETWORK_PROVIDED, subscriberRecord.getCallingParty()));
            initialDpArg.setLocationNumber(new LocationNumber(dev.ocean.isup.enums.NatureOfAddress.INTERNATIONAL_NUMBER, false, dev.ocean.isup.enums.NumberingPlan.ISDN, AddressPresentationRestricted.PRESENTATION_ALLOWED, Screening.NETWORK_PROVIDED, subscriberRecord.getVlrAddress()));
            initialDpArg.setBearerCapability(new byte[]{(byte) 0x80, (byte) 0x03, (byte) 0x80, (byte) 0x90, (byte) 0xa3});
            initialDpArg.setEventTypeBCSM(EventTypeBCSM.COLLECT_INFO);
            initialDpArg.setImsi(new IMSI(subscriberRecord.getImsi()));
            LocationInformation locationInformation = new LocationInformation();
            locationInformation.setAgeOfLocationInformation(0);
            locationInformation.setVlrNumber(new ISDNAddressString(AddressNature.INTERNATIONAL_NUMBER,
                    dev.ocean.sigtran.map.parameters.NumberingPlan.ISDN, subscriberRecord.getVlrAddress()));
            CellGlobalIdOrServiceAreaIdFixedLength cellGlobalIdOrServiceAreaIdFixedLength
                    = new CellGlobalIdOrServiceAreaIdFixedLength(new CGI(configuration.getMcc(), configuration.getMnc(),
                    subscriberRecord.getLac(), subscriberRecord.getCellId()));

            locationInformation.setCellGlobalIdOrServiceAreaIdOrLAI(
                    new CellGlobalIdOrServiceAreaIdOrLAI(cellGlobalIdOrServiceAreaIdFixedLength));
            initialDpArg.setLocationInformation(locationInformation);

            ExtBasicServiceCode extBasicServiceCode = new ExtBasicServiceCode();
            extBasicServiceCode.setExtTeleService(new ExtTeleServiceCode(TeleServiceCodes.TELEPHONY));

            initialDpArg.setExtBasicServiceCode(extBasicServiceCode);
            initialDpArg.setCallReferenceNumber(new CallReferenceNumber(random.nextInt(Integer.SIZE - 1)));
            initialDpArg.setMscAddress(
                    new ISDNAddressString(AddressNature.INTERNATIONAL_NUMBER,
                            dev.ocean.sigtran.map.parameters.NumberingPlan.ISDN,
                            subscriberRecord.getMscNumber()));

            CalledPartyBCDNumber.TypeOfNumber typeOfNumber = CalledPartyBCDNumber.TypeOfNumber.INTERNATIONAL_NUMBER;
            if (subscriberRecord.getCalledParty().length() <= 6) {
                typeOfNumber = CalledPartyBCDNumber.TypeOfNumber.UNKNOWN;
            }

            CalledPartyBCDNumber calledPartyBCDNumber = new CalledPartyBCDNumber(typeOfNumber,
                    CalledPartyBCDNumber.NumberingPlanIdentification.ISDN_TELEPHONY,
                    subscriberRecord.getCalledParty());

            initialDpArg.setCalledPartyBCDNumber(calledPartyBCDNumber);

            initialDpArg.setEventTime(new TimeAndTimeZone(Calendar.getInstance()));

            CAPDialogAttachment capDialogAttachment = new CAPDialogAttachment();
            capDialogAttachment.setCallTotalDuration(subscriberRecord.getCallDuration());
            capDialogAttachment.setMtCall(false);
            capDialogAttachment.setRequestTime(System.currentTimeMillis());
            capDialogueV2.attach(capDialogAttachment);
            capDialogueV2.sendCAPInitialDp(initialDpArg);
            capDialogueV2.requestDelimiter();
            logger.debug("Call Event sent dialogId = " + capDialogueV2.getDialogueId() + " subscriber =" + subscriberRecord);
        } catch (Exception e) {
            logger.error("Error occurred during initializing VOICE Initial DP.SimulationData = " + subscriberRecord, e);
        }
    }

    public static void main(String[] args) throws Exception {
        try {
            new SigtranInitializer().initialize();
        } catch (Throwable t) {
            t.printStackTrace();
        }

        Properties kafkaProperties = new Properties();
        kafkaProperties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, configuration.getBootstrapServer());
        kafkaProperties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        kafkaProperties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, SubscriberRecordSerializer.class.getName());

        KafkaProducer<String, SubscriberRecord> kafkaProducer = new KafkaProducer(kafkaProperties);
        long start = System.currentTimeMillis();
        long count = 0;

//        while (true) {
//            for (long msisdn = 994991200001l, imsi = 700000991200001l; msisdn < 994991400000l; msisdn++, imsi++) {
//                SubscriberRecord subscriberRecord = new SubscriberRecord();
//                subscriberRecord.setImsi(String.valueOf(imsi));
//                subscriberRecord.setServiceKey(201);
//                subscriberRecord.setMscNumber("994550000121");
//                Random random = new Random(System.currentTimeMillis());
//                int callDuration = random.nextInt((120 - 100) + 1) + 100;
//                subscriberRecord.setCallDuration(callDuration);
//                subscriberRecord.setCalledParty("994702011342");
//                subscriberRecord.setCallingParty(String.valueOf(msisdn));
//                subscriberRecord.setCellId(1221);
//                subscriberRecord.setLac(922);
//                subscriberRecord.setVlrAddress("994550000121");
//                ProducerRecord<String, SubscriberRecord> producerRecord = new ProducerRecord("subsc_topic",
//                        UUID.randomUUID().toString(), subscriberRecord);
//
//                kafkaProducer.send(producerRecord);
//            }
//            Thread.sleep(100);
//        }
    }
}
