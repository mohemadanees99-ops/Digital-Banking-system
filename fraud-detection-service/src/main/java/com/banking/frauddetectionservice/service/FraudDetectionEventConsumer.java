package com.banking.frauddetectionservice.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.KafkaListeners;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.util.Map;

@Service
@Slf4j
public class FraudDetectionEventConsumer {

    private final FraudDetectionService fraudDetectionService;

    public FraudDetectionEventConsumer(FraudDetectionService fraudDetectionService) {
        this.fraudDetectionService = fraudDetectionService;
    }

    /**
     * Listens to transaction initiated topic
     * Every transaction goes through fraud checking before completed
     * @param payload
     */

    @KafkaListener(topics = "transaction.initiated", groupId = "fraud-service-group")
    public void consumerTransactionInitiated(
            @Payload Map<String, Object> payload
            ){
        log.info("Received transaction for fraud checking: {}",
                payload.get("transactionId"));
        try {
            fraudDetectionService.checkTransaction(payload);

        }
        catch (Exception e){
            log.error("Error processing fraud check for transaction: {}", e.getMessage(), e);
        }
    }
}
