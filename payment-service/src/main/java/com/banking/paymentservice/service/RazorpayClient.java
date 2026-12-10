package com.banking.paymentservice.service;

import org.json.JSONObject;

import java.util.UUID;

public class RazorpayClient {

    private final String keyId;
    private final String keySecret;

    public RazorpayClient(String keyId, String keySecret) {
        this.keyId = keyId;
        this.keySecret = keySecret;
    }

    public String createOrder(JSONObject orderRequest) {
        return "order_" + UUID.randomUUID().toString().replace("-", "").substring(0, 14);
    }
}
