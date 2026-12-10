package com.banking.paymentservice.service;

import com.banking.paymentservice.controller.RazorpayException;
import com.banking.paymentservice.dto.CreatePaymentRequest;
import com.banking.paymentservice.dto.PaymentOrderResponse;
import com.banking.paymentservice.entity.Payment;
import com.banking.paymentservice.entity.PaymentStatus;
import com.banking.paymentservice.repository.PaymentRepository;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.json.JSONObject;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

@Service
@Slf4j


public class PaymentService {


    private final PaymentRepository paymentRepository;

    private final KafkaTemplate<String, Object> kafkaTemplate;
    @Value("${razorpay.key-id}")
    private String keyid;

    @Value("${razorpay.key-secret}")
    private String keySecret;


    private static final String PAYMENT_COMPLETED_TOPIC = "payment.completed";
    private static final String PAYMENT_FAILED_TOPIC = "payment.failed";

    public PaymentService(PaymentRepository paymentRepository, KafkaTemplate<String, Object> kafkaTemplate) {
        this.paymentRepository = paymentRepository;
        this.kafkaTemplate = kafkaTemplate;
    }


    /**
     * Crate Razor Payment Order her
     *
     * FLOW THIS:
     * 1. Create order in razorpay
     * 2. Save payment record in Database
     * 3. Return order details to frontend
     * 4. Frontend show razorpay checkout
     * 5. User payment
     * 6. Razorpay calling for a webhook
     * @param request
     * @return
     */
    @SneakyThrows
    public PaymentOrderResponse createPaymentOrder(CreatePaymentRequest request) throws RazorpayException{

        log.info("Create payment order for account: {} amount: {}",
                request.getAccountNumber(), request.getAmount());

        RazorpayClient razorpayClient = new RazorpayClient(keyid, keySecret);


        //Converted Amount
        int convertedAmount = request.getAmount()
                .multiply(BigDecimal.valueOf(100))
                .intValue();

        JSONObject orderRequest = new JSONObject();
        orderRequest.put("amount", convertedAmount);
        orderRequest.put("currency", "USD/LKR");
        orderRequest.put("receipt", "rcpt_" + System.currentTimeMillis() + UUID.randomUUID().toString()
                .replace("_", "").substring(0,10));

        String razorpayOrderId = razorpayClient.createOrder(orderRequest);

        log.info("Razorpay order created: {}", razorpayOrderId);

        // Save Payment Record
        Payment payment = new Payment();
        payment.setRazorpayOrderId(razorpayOrderId);
        payment.setAccountNumber(request.getAccountNumber());
        payment.setAmount(request.getAmount());
        payment.setCurrency("USD/LKR");
        payment.setStatus(PaymentStatus.CREATED);
        payment.setDescription(request.getDescription());

        Payment savedPayment = paymentRepository.save(payment);

        return new PaymentOrderResponse(
                savedPayment.getId(),
                razorpayOrderId,
                request.getAmount(),
                "USD/LKR",
                "CREATED",
                keyid
        );



    }

    public void handleWebhook(Map<String, Object> payload){
        log.info("Received Razorpay webhook: {}", payload.get("event"));

        String event = (String) payload.get("event");

        if ("payment.captured".equals(event)){
            handlePaymentSuccess(payload);
        }

        else if ("payment.failed".equals(event)){
            hadlePaymentFailure(payload);
        }

    }

    /**public void handlePaymentSuccess(Map<String, Object> payload{
        try {
            Map<String, Object> paymentDate = extractPaymentDate(payload);
            String orderId = (String) paymentDate.get("order_id");
            String paymentId = (String) paymentDate.get("id");

            Optional<Payment> payment = Optional.ofNullable(paymentRepository.findByRazorpayOrderId(orderId)
                    .orElseThrow(() -> new RuntimeException(
                            "Payment not found order:" + orderId
                    )));

            payment.stream();
            Class<? extends Optional> aClass = payment.getClass();
        }
        catch (Exception e){

        }
    }**/
    public void handlePaymentSuccess(Map<String, Object> payload) {

        try {

            Map<String, Object> paymentData =
                    extractPaymentData(payload);

            String orderId =
                    (String) paymentData.get("order_id");

            String paymentId =
                    (String) paymentData.get("id");

            Payment payment = paymentRepository.findByRazorpayOrderId(orderId).orElseThrow(() -> new RuntimeException("Payment not found order: " + orderId));

            payment.setRazorpayPaymentId(paymentId);
            payment.setStatus(PaymentStatus.COMPLETED);

            paymentRepository.save(payment);

            Map<String, Object> event = new HashMap<>();
            event.put("paymentId", payment.getId());
            event.put("accountNumber", payment.getAccountNumber());
            event.put("amount", payment.getAmount());
            event.put("razorpayPaymentId", paymentId);

            kafkaTemplate.send(PAYMENT_COMPLETED_TOPIC, payment.getId(), event);

            log.info(
                    "Payment completed. Order ID: {}, Payment ID: {}",
                    orderId,
                    paymentId
            );

        } catch (Exception e) {

            log.error(
                    "Error handling payment success: {}",
                    e.getMessage()
            );
        }
    }

    private void hadlePaymentFailure(Map<String , Object> payload){
        try {
            Map<String, Object> paymentData =
                    extractPaymentData(payload);

            String orderId =
                    (String) paymentData.get("order_id");

            Payment payment = paymentRepository.findByRazorpayOrderId(orderId).orElseThrow(() -> new RuntimeException("Payment not found order: " + orderId));

            payment.setStatus(PaymentStatus.FAILED);
            payment.setFailureReason("Payment failed via Razorpay");
            paymentRepository.save(payment);


            Map<String, Object> event = new HashMap<>();
            event.put("paymentId", payment.getId());
            event.put("accountNumber", payment.getAccountNumber());
            event.put("amount", payment.getAmount());
            event.put("reason", "Payment failed via Razorpay");


            kafkaTemplate.send(PAYMENT_FAILED_TOPIC, payment.getId(), event);

            log.warn("Payment failed: {}", payment.getId());
        }
        catch (Exception e){

            log.error("Error handling payment failure: {}", e.getMessage());

        }
    }

    private Map<String, Object> extractPaymentData(Map<String, Object> payload) {

        Map<String, Object> entity = (Map<String, Object>) payload.get("payload");

        Map<String, Object> paymentWrapper = (Map<String, Object>) entity.get("payment");

        return (Map<String, Object>) paymentWrapper.get("entity");
    }
}
