package com.banking.accountservice.controller;

import com.banking.accountservice.dto.AccountResponse;
import com.banking.accountservice.dto.CreateAccountRequest;
import com.banking.accountservice.service.AccountService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;

@RestController
@RequestMapping("/api/v1/accounts")
@Slf4j
@RequiredArgsConstructor
public class AccountController {

    private final AccountService accountService;

    /**
     * Create new account
     */
    @PostMapping
    public ResponseEntity<AccountResponse> createAccount(
            @Valid @RequestBody CreateAccountRequest request) {

        return ResponseEntity
                .status(HttpStatus.CREATED)
                .body(accountService.createAccount(request));
    }

    /**
     * Get account details
     */
    @GetMapping("/{accountNumber}")
    public ResponseEntity<AccountResponse> getAccount(
            @PathVariable("accountNumber") String accountNumber) {

        return ResponseEntity.ok(
                accountService.getAccount(accountNumber)
        );
    }

    /**
     * Get account balance
     */
    @GetMapping("/{accountNumber}/balance")
    public ResponseEntity<BigDecimal> getBalance(
            @PathVariable("accountNumber") String accountNumber) {

        return ResponseEntity.ok(
                accountService.getBalance(accountNumber)
        );
    }

    /**
     * Block account
     * Called by Fraud Detection Service
     */
    @PutMapping("/{accountNumber}/block")
    public ResponseEntity<String> blockAccount(
            @PathVariable("accountNumber") String accountNumber) {

        accountService.blockAaccount(accountNumber);

        return ResponseEntity.ok(
                "Account blocked successfully"
        );
    }

    /**
     * SAGA Step 1 - Deduct balance
     */
    @PutMapping("/{accountNumber}/deduct")
    public ResponseEntity<String> deductBalance(
            @PathVariable("accountNumber") String accountNumber,
            @RequestParam BigDecimal amount) {

        accountService.deductBalance(accountNumber, amount);

        return ResponseEntity.ok(
                "Balance deducted successfully"
        );
    }

    /**
     * SAGA Step 4 - Credit balance
     *
     * Called by Transaction Service for:
     * 1. Fraud detected -> refund sender
     * 2. Successful transaction -> credit receiver
     */
    @PatchMapping("/{accountNumber}/credit")
    public ResponseEntity<String> creditBalance(
            @PathVariable("accountNumber") String accountNumber,
            @RequestParam BigDecimal amount) {

        accountService.creditBalance(accountNumber, amount);

        return ResponseEntity.ok(
                "Balance credited successfully"
        );
    }
}