package com.banking.transectionservice.service;
import com.banking.transectionservice.entity.TransactionStatus;
import com.banking.transectionservice.client.AccountServiceClient;
import com.banking.transectionservice.dto.TransactionResponse;
import com.banking.transectionservice.dto.TransferRequest;
import com.banking.transectionservice.entity.Transaction;
import com.banking.transectionservice.entity.TransactionType;
import com.banking.transectionservice.event.TransactionCompletedEvent;
import com.banking.transectionservice.event.TransactionInitiatedEvent;
import com.banking.transectionservice.repository.TransactionRepository;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.*;
import java.util.stream.Collectors;

@Service
@Slf4j
public class TransactionService {

    private final TransactionRepository transactionRepository;
    private final AccountServiceClient accountServiceClient;

    private final KafkaTemplate<String, Object> kafkaTemplate;

    private final RedisTemplate<String , String> redisTemplate;

    public TransactionService(TransactionRepository transactionRepository, AccountServiceClient accountServiceClient, KafkaTemplate<String, Object> kafkaTemplate, RedisTemplate<String, String> redisTemplate) {
        this.transactionRepository = transactionRepository;
        this.accountServiceClient = accountServiceClient;
        this.kafkaTemplate = kafkaTemplate;
        this.redisTemplate = redisTemplate;
    }

    private static final String TRANSACTION_INITIATED_TOPIC = "transaction.initiated";
    private static final String TRANSACTION_COMPLETED_TOPIC = "transaction.completed";
    private static final String TRANSACTION_REFUNDED_TOPIC = "transaction.refunded";
    private static final String FRAUD_DETECTED_TOPIC = "fraud.detected";

    /**
     * SAGA STEP 1--> Initiate transfer
     * Deduct from via feign
     * Save transaction as a PROCESSING
     * Publish events to kafka for fraud checking her
     * @param request
     * @return
     */
    public TransactionResponse transfer(TransferRequest request){
        log.info("SAGA START - Transfer: {} -> {} amount: {}",
                request.getSenderAccountNumber(),
                request.getReceiverAccountNumber(),
                request.getAmount());

        //SAGA STEP 1: Deduct from sender
        accountServiceClient.deductBalance(
                request.getSenderAccountNumber(),
                request.getAmount()
        );

        Transaction transaction = new Transaction();

        transaction.setSenderAccountNumber(request.getSenderAccountNumber());
        transaction.setReceiverAccountNumber(request.getReceiverAccountNumber());
        transaction.setAmount(request.getAmount());
        transaction.setType(TransactionType.TRANSFER);
        transaction.setStatus(TransactionStatus.PROCESSING);
        transaction.setDescription(request.getDescription());
        transaction.setReferenceNumber(UUID.randomUUID().toString());

        Transaction savedTransaction = transactionRepository.save(transaction);
        log.info("Transaction saved as Processing: {}", savedTransaction.getId());

        //SAGA STEP NUMBER 2 HER - Publish fraud check her
        TransactionInitiatedEvent transactionInitiatedEvent = new TransactionInitiatedEvent(
                savedTransaction.getId(),
                savedTransaction.getSenderAccountNumber(),
                savedTransaction.getReceiverAccountNumber(),
                savedTransaction.getAmount(),
                savedTransaction.getDescription()
        );

        kafkaTemplate.send(TRANSACTION_INITIATED_TOPIC, savedTransaction.getId(), transactionInitiatedEvent);
        log.info("SAGA STEP 2 - TransactionInitiatedEvent published: {}", savedTransaction.getId());

        return mapToRespose(savedTransaction);

    }


    public TransactionResponse getTransaction(String transactionID){
        return mapToRespose(transactionRepository
                .findById(transactionID)
                .orElseThrow(() -> new RuntimeException("Transaction not found "+ transactionID)));
    }

    public List<TransactionResponse> getTransactionHistory(String accountNumber){
        return transactionRepository
                .findBySenderAccountNumberOrderByCreatedAtDesc(accountNumber)
                .stream()
                .map(this::mapToRespose)
                .collect(Collectors.toList());
    }

    public TransactionResponse verifyOTP(String transactionID, String otp){
        log.info("OTP verification for the transaction: {}", transactionID);

        Transaction transaction = transactionRepository.findById(transactionID)
                .orElseThrow(() -> new RuntimeException(
                        "Transaction not found " + transactionID
                ));

        String otpKey = "verification:otp" + transactionID;
        String storedOtp = redisTemplate.opsForValue().get(otpKey);

        if (storedOtp == null){
            //OTP expired her
            log.warn("OTP expired for the transaction: {}", transactionID);
            completeTransaction(transaction);
            return mapToRespose(transaction);
        }
        if (!storedOtp.equals(otp)){
            //Bock the account then you can get the refund you amount her
            log.warn("Wrong OTP - Blocked account ans refunded: {}", transactionID);
            redisTemplate.delete(otpKey);
            blockAccountAndCompensate(transaction,
                    "Wrong OTP entered her - Your transaction failed her, " +
                    "account blocked for your security purposes only");

            return mapToRespose(transaction);
        }

        //OTP Correction - complete transaction
        log.info("OTP verification - completing transaction: {}", transactionID);
        redisTemplate.delete(otpKey);
        completeTransaction(transaction);
        return mapToRespose(transaction);
    }

    //Build the compensateTransaction statement her
    //Credit money to back sender
    private void compensateTransaction(Transaction transaction) {

        log.warn(
                "SAGA COMPENSATION - Refunding: {} amount: {}",
                transaction.getSenderAccountNumber(),
                transaction.getAmount()
        );

        // Credit money back to sender
        accountServiceClient.creditBalance(
                transaction.getSenderAccountNumber(),
                transaction.getAmount()
        );

        transaction.setStatus(TransactionStatus.FLAGGED);

        String reason = "SAGA Compensation executed";

        transaction.setFailureReason(
                reason + " - amount refunded at " + LocalDateTime.now()
        );

        transactionRepository.save(transaction);

        // Publish refund event
        Map<String, Object> refundEvent = new HashMap<>();
        refundEvent.put("transactionId", transaction.getId());
        refundEvent.put(
                "senderAccountNumber",
                transaction.getSenderAccountNumber()
        );
        refundEvent.put("amount", transaction.getAmount());
        refundEvent.put("reason", reason);

        kafkaTemplate.send(
                TRANSACTION_REFUNDED_TOPIC,
                transaction.getId(),
                refundEvent
        );

        log.info(
                "SAGA Compensation complete - {} refunded to {}",
                transaction.getAmount(),
                transaction.getSenderAccountNumber()
        );
    }

    //Block Account And Compensate method
    private void blockAccountAndCompensate(Transaction transaction, String reason){
        //Publish fraud detected is her => Account Services Will Blocked
        Map<String, Object> fraudEvent = new HashMap<>();
        fraudEvent.put("transactionId", transaction.getId());
        fraudEvent.put("accountNumber", transaction.getSenderAccountNumber());
        fraudEvent.put("reason", reason);


        kafkaTemplate.send(FRAUD_DETECTED_TOPIC, transaction.getSenderAccountNumber(), fraudEvent);
        log.warn("fraud.detected published - ccount: {} will be blocked, kindly connect to the bank", transaction.getAmount());

        //Saga compensation - refund sender
        completeTransaction(transaction);
    }

    //Complete Transaction her
    private void completeTransaction(Transaction transaction){
        transaction.setStatus(TransactionStatus.COMPLETED);
        transaction.setCompleteAt(LocalDateTime.now());
        transactionRepository.save(transaction);

        TransactionCompletedEvent completedEvent = new TransactionCompletedEvent(
                transaction.getId(),
                transaction.getSenderAccountNumber(),
                transaction.getReceiverAccountNumber(),
                transaction.getAmount(),
                transaction.getDescription()
        );
        kafkaTemplate.send(TRANSACTION_COMPLETED_TOPIC, transaction.getId(), completedEvent);

        log.info("Saga Completed - Transaction {} completed", transaction.getId());

    }

    public void processCleanResult(String transactionID){
        Transaction transaction = transactionRepository.findById(transactionID)
                .orElseThrow(() -> new RuntimeException(
                        "Transaction not found " + transactionID
                ));

        if (transaction.getStatus() != TransactionStatus.PROCESSING){
            log.warn("Transaction {} not PROCESSING - skipping", transactionID);

            return;
        }
        completeTransaction(transaction);

    }

    private TransactionResponse mapToRespose(Transaction savedTransaction) {
        TransactionResponse response = new TransactionResponse();

        response.setId(savedTransaction.getId());
        response.setSenderAccountNumber(
                savedTransaction.getSenderAccountNumber()
        );
        response.setReceiverAccountNumber(
                savedTransaction.getReceiverAccountNumber()
        );
        response.setAmount(savedTransaction.getAmount());
        response.setType(savedTransaction.getType());
        response.setStatus(savedTransaction.getStatus());
        response.setDescription(savedTransaction.getDescription());
        response.setReferenceNumber(savedTransaction.getReferenceNumber());
        response.setFailureReason(savedTransaction.getFailureReason());
        response.setCreatedAt(savedTransaction.getCreatedAt());
        response.setCompleteAt(savedTransaction.getCompleteAt());

        return response;

    }


}
