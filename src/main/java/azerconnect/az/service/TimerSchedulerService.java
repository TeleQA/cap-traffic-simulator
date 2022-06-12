package azerconnect.az.service;

import azerconnect.az.SigtranInitializer;
import azerconnect.az.model.CAPDialogAttachment;
import azerconnect.az.model.messages.AnswerMessage;
import azerconnect.az.model.messages.CallReleaseMessage;
import azerconnect.az.model.messages.ChunkExitedMessage;
import dev.ocean.isup.enums.CodingStandard;
import dev.ocean.sigtran.cap.CAPDialogueV2;
import dev.ocean.sigtran.cap.CAPStack;
import dev.ocean.sigtran.cap.callcontrol.general.ApplyChargingReportArg;
import dev.ocean.sigtran.cap.callcontrol.general.CAMELCallResult;
import dev.ocean.sigtran.cap.callcontrol.general.EventTypeBCSM;
import dev.ocean.sigtran.cap.callcontrol.v2.EventReportBCSMArgImpl;
import dev.ocean.sigtran.cap.callcontrol.v2.EventSpecificInformationBCSMImpl;
import dev.ocean.sigtran.cap.callcontrol.v2.TimeDurationChargingResult;
import dev.ocean.sigtran.cap.parameters.*;
import dev.ocean.sigtran.cap.parameters.ITU.Q_850.Cause;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.log4j.Logger;
import org.codehaus.jackson.map.ObjectMapper;

import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.Executors;

public class TimerSchedulerService {
    private final Logger logger = Logger.getLogger(TimerSchedulerService.class);
    private KafkaProducer<String, String> kafkaProducer;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final CAPStack capStack;

    public TimerSchedulerService(CAPStack capStack) {
        this.capStack = capStack;
        initializeSchedulerProducer();
        initializeCallReleaseConsumer();
        initializeChunkExitedConsumer();
        initializeAnswerConsumer();
    }

    private void initializeSchedulerProducer() {
        Properties kafkaProperties = new Properties();
        kafkaProperties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, SigtranInitializer.getConfiguration().getBootstrapServer());
        kafkaProperties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        kafkaProperties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        kafkaProducer = new KafkaProducer(kafkaProperties);
    }

    private void initializeCallReleaseConsumer() {
        Properties kafkaProperties = new Properties();
        kafkaProperties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, SigtranInitializer.getConfiguration().getBootstrapServer());
        kafkaProperties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        kafkaProperties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        kafkaProperties.put(ConsumerConfig.GROUP_ID_CONFIG, "call_release_topic_group");
        KafkaConsumer<String, String> kafkaConsumer = new KafkaConsumer(kafkaProperties);
        kafkaConsumer.subscribe(List.of(SigtranInitializer.getConfiguration().getCallReleaseTopic()));
        Executors.newSingleThreadExecutor().submit(() -> {
            while (!(Thread.currentThread().isInterrupted())) {
                ConsumerRecords<String, String> records
                        = kafkaConsumer.poll(Duration.of(10, ChronoUnit.MILLIS));
                for (ConsumerRecord<String, String> record : records) {
                    try {
                        CallReleaseMessage callReleaseMessage =
                                objectMapper.readValue(record.value(), CallReleaseMessage.class);
                        onDisconnectTime(callReleaseMessage.getDialogId(),
                                callReleaseMessage.getTotalUsage());
                    } catch (Exception e) {
                        e.printStackTrace();
                    }
                }
            }
        });
    }

    private void initializeAnswerConsumer() {
        Properties kafkaProperties = new Properties();
        kafkaProperties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, SigtranInitializer.getConfiguration().getBootstrapServer());
        kafkaProperties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        kafkaProperties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        kafkaProperties.put(ConsumerConfig.GROUP_ID_CONFIG, "answer_topic_group");
        KafkaConsumer<String, String> kafkaConsumer = new KafkaConsumer(kafkaProperties);
        kafkaConsumer.subscribe(List.of(SigtranInitializer.getConfiguration().getAnswerTopic()));
        Executors.newSingleThreadExecutor().submit(() -> {
            while (!(Thread.currentThread().isInterrupted())) {
                ConsumerRecords<String, String> records
                        = kafkaConsumer.poll(Duration.of(10, ChronoUnit.MILLIS));
                for (ConsumerRecord<String, String> record : records) {
                    try {
                        AnswerMessage answerMessage =
                                objectMapper.readValue(record.value(), AnswerMessage.class);

                        onAnswer(answerMessage.getDialogId());
                    } catch (Exception e) {
                        e.printStackTrace();
                    }
                }
            }
        });
    }

    private void initializeChunkExitedConsumer() {
        Properties kafkaProperties = new Properties();
        kafkaProperties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, SigtranInitializer.getConfiguration().getBootstrapServer());
        kafkaProperties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        kafkaProperties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        kafkaProperties.put(ConsumerConfig.GROUP_ID_CONFIG, "chunk_exited_topic_group");
        KafkaConsumer<String, String> kafkaConsumer = new KafkaConsumer(kafkaProperties);
        kafkaConsumer.subscribe(List.of(SigtranInitializer.getConfiguration().getAcrTopic()));
        Executors.newSingleThreadExecutor().submit(() -> {
            while (!(Thread.currentThread().isInterrupted())) {
                ConsumerRecords<String, String> records
                        = kafkaConsumer.poll(Duration.of(10, ChronoUnit.MILLIS));
                for (ConsumerRecord<String, String> record : records) {
                    try {
                        ChunkExitedMessage chunkExitedMessage =
                                objectMapper.readValue(record.value(), ChunkExitedMessage.class);
                        if (Math.abs(chunkExitedMessage.getEventTimeStamp() - System.currentTimeMillis()) > 20) {
                            logger.warn("Lack detected on scheduler events");
                        }
                        onMaxCallPeriodDurationExited(chunkExitedMessage.getDialogId(),
                                chunkExitedMessage.getUsage());
                    } catch (Exception e) {
                        e.printStackTrace();
                    }
                }
            }
        });
    }

    private void onDisconnectTime(long dialogueId, int totalUsage) {
        CAPDialogueV2 dialogue = (CAPDialogueV2) capStack.getCAPProvider().getDialogue(dialogueId);
        CAPDialogAttachment capDialogAttachment = (CAPDialogAttachment) dialogue.getAttachment();

        EventReportBCSMArgImpl disconnectErb = prepareDisconnectEventReportBCSM(capDialogAttachment.isMtCall());
        ApplyChargingReportArg applyChargingReportArg = prepareApplyChargingReport(totalUsage, false);
        try {
            dialogue.sendCAPApplyChargingReport(applyChargingReportArg);
            dialogue.sendCAPEventReportBCSM(disconnectErb);
            dialogue.requestDelimiter();
            logger.debug("Call finished. dialogId = " + dialogueId);
        } catch (Exception e) {
            logger.error("Error occurred while sending ODisconnect event to SCF. " + dialogue, e);
        }
    }


    private void onAnswer(long dialogId) {
        CAPDialogueV2 dialogue = (CAPDialogueV2) capStack.getCAPProvider().getDialogue(dialogId);
        CAPDialogAttachment capDialogAttachment = (CAPDialogAttachment) dialogue.getAttachment();
        capDialogAttachment.setRequestTime(System.currentTimeMillis());
        EventReportBCSMArgImpl answerErb = prepareAnswerEvent(capDialogAttachment.isMtCall());
        try {
            dialogue.sendCAPEventReportBCSM(answerErb);
            dialogue.requestDelimiter();
            logger.debug("Call answered. dialogId = " + dialogId);
        } catch (Exception e) {
            logger.error("Error occurred while sending OAnswer event");
        }
    }

    private EventReportBCSMArgImpl prepareAnswerEvent(boolean mtCall) {
        EventTypeBCSM answerEvent = EventTypeBCSM.O_ANSWER;
        LegType legType = LegType.LEG2;
        if (mtCall) {
            answerEvent = EventTypeBCSM.T_ANSWER;
            legType = LegType.LEG1;
        }
        EventReportBCSMArgImpl eventReportBCSMArg = new EventReportBCSMArgImpl(answerEvent);
        eventReportBCSMArg.setLegId(new ReceivingSideID(legType));
        eventReportBCSMArg.setMiscCallInfo(new MiscCallInfo(MiscCallInfo.MessageType.REQUEST));
        return eventReportBCSMArg;
    }

    private void onMaxCallPeriodDurationExited(long dialogueId, int usage) {
        try {
            CAPDialogueV2 dialogue = (CAPDialogueV2) capStack.getCAPProvider().getDialogue(dialogueId);
            if (dialogue != null) {
                try {
                    ApplyChargingReportArg applyChargingReportArg = prepareApplyChargingReport(usage, true);
                    dialogue.sendCAPApplyChargingReport(applyChargingReportArg);
                    CAPDialogAttachment capDialogAttachment = (CAPDialogAttachment) dialogue.getAttachment();
                    capDialogAttachment.setRequestTime(System.currentTimeMillis());
                    dialogue.requestDelimiter();
                    logger.debug("Granted call chunk exited. Requesting next chung from OCS dialogId = " + dialogueId);
                } catch (Exception e) {
                    logger.error("Error occurred while send ACR " + dialogue, e);
                }
            } else {
                logger.error("No active CAP Dialogue found " + dialogueId + " usage " + usage);
            }
        } catch (Throwable t) {
            t.printStackTrace();
        }
    }

    private ApplyChargingReportArg prepareApplyChargingReport(int duration, boolean activeLeg) {
        ReceivingSideID receivingSideID = new ReceivingSideID(LegType.LEG1);
        TimeIfNoTariffSwitch timeIfNoTariffSwitch = new TimeIfNoTariffSwitch(duration);
        TimeInformation timeInformation = new TimeInformation(timeIfNoTariffSwitch);
        TimeDurationChargingResult timeDurationChargingResult = new TimeDurationChargingResult(receivingSideID, timeInformation);
        timeDurationChargingResult.setLegActive(activeLeg);
        CAMELCallResult camelCallResult = new CAMELCallResult(timeDurationChargingResult);
        return new ApplyChargingReportArg(camelCallResult);
    }

    private EventReportBCSMArgImpl prepareDisconnectEventReportBCSM(boolean isMtCall) {
        EventTypeBCSM disconnectEvent = EventTypeBCSM.O_DISCONNECT;

        if (isMtCall) {
            disconnectEvent = EventTypeBCSM.T_DISCONNECT;
        }

        EventReportBCSMArgImpl eventReportBCSMArg = new EventReportBCSMArgImpl(disconnectEvent);
        eventReportBCSMArg.setLegId(new ReceivingSideID(LegType.LEG1));

        Cause cause = new Cause();
        cause.setLocation(Cause.Location.U);
        cause.setCodingStandard(CodingStandard.CCITT);
        cause.setCauseValue(Cause.CauseValue.NORMAL_CALL_CLEARING);

        DisconnectSpecificInfo disconnectSpecificInfo = new DisconnectSpecificInfo(cause);
        EventSpecificInformationBCSMImpl eventSpecificInformationBCSM = EventSpecificInformationBCSMImpl.createODisconnectSpecificInf(disconnectSpecificInfo);
        eventReportBCSMArg.setEventSpecificInformationBCSM(eventSpecificInformationBCSM);
        eventReportBCSMArg.setMiscCallInfo(new MiscCallInfo(MiscCallInfo.MessageType.REQUEST));
        return eventReportBCSMArg;
    }

    public void scheduleTask(ProducerRecord producerRecord) {
        kafkaProducer.send(producerRecord);
    }

}
