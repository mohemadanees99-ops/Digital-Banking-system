package com.banking.accountservice.service;

import com.banking.accountservice.dto.AccountResponse;
import com.banking.accountservice.dto.CreateAccountRequest;
import com.banking.accountservice.entity.AccountStatus;
import com.banking.accountservice.entity.AccountType;
import com.banking.accountservice.entity.account;
import com.banking.accountservice.repository.AccountRepository;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.security.SecureRandom;

@Service
@Slf4j
public class AccountService {

    private final AccountRepository accountRepository;

    private static final SecureRandom secureRandom = new SecureRandom();

    public AccountService(AccountRepository accountRepository) {
        this.accountRepository = accountRepository;
    }

    public AccountResponse createAccount(CreateAccountRequest request) {

        log.info("Create account for: {}", request.getEmail());

        if (accountRepository.existsByEmail(request.getEmail())) {
            throw new RuntimeException(
                    "Account already exists for email: " + request.getEmail()
            );
        }

        account account = new account();

        account.setAccountHolderName(request.getAccountHolderName());
        account.setEmail(request.getEmail());
        account.setPhone(request.getPhone());

        account.setAccountType(request.getAccountType());

        account.setStatus(AccountStatus.ACTIVE);
        account.setBalance(request.getInitialDeposit());
        account.setAccountNumber(generateAccountNumber());

        account.setDailyTransectionLimit(
                request.getAccountType() == AccountType.SAVINGS
                        ? new BigDecimal("100000")
                        : new BigDecimal("400000")
        );

        account savedAccount = accountRepository.save(account);

        log.info("Account created: {}", savedAccount.getAccountNumber());

        return mapToResponse(savedAccount);
    }

    public AccountResponse getAccount(String accountNumber) {

        account account = accountRepository
                .findByAccountNumber(accountNumber)
                .orElseThrow(() ->
                        new RuntimeException("Account not found: " + accountNumber)
                );

        return mapToResponse(account);
    }

    public BigDecimal getBalance(String accountNumber) {

        account account = accountRepository
                .findByAccountNumber(accountNumber)
                .orElseThrow(() ->
                        new RuntimeException("Account not found: " + accountNumber)
                );

        return account.getBalance();
    }

    /**
     * Block account.
     * Called by Fraud Detection Service.
     */
    public void blockAaccount(String accountNumber) {

        log.info("Blocking account: {}", accountNumber);

        account account = accountRepository
                .findByAccountNumber(accountNumber)
                .orElseThrow(() ->
                        new RuntimeException("Account not found: " + accountNumber)
                );

        account.setStatus(AccountStatus.BLOCKED);

        accountRepository.save(account);

        log.info("Account blocked: {}", accountNumber);
    }

    /**
     * Deduct balance from sender account.
     */
    public void deductBalance(
            String accountNumber,
            BigDecimal amount
    ) {

        log.info(
                "Deducting balance {} from account: {}",
                amount,
                accountNumber
        );

        account account = accountRepository
                .findByAccountNumber(accountNumber)
                .orElseThrow(() ->
                        new RuntimeException("Account not found: " + accountNumber)
                );

        if (account.getStatus() != AccountStatus.ACTIVE) {
            throw new RuntimeException(
                    "Account is not active: " + accountNumber
            );
        }

        if (account.getBalance().compareTo(amount) < 0) {
            throw new RuntimeException(
                    "Insufficient funds for account: " + accountNumber
            );
        }

        account.setBalance(
                account.getBalance().subtract(amount)
        );

        accountRepository.save(account);

        log.info(
                "Balance updated. New balance: {}",
                account.getBalance()
        );
    }

    /**
     * Credit balance to account.
     */
    public void creditBalance(
            String accountNumber,
            BigDecimal amount
    ) {

        log.info(
                "Crediting {} to account: {}",
                amount,
                accountNumber
        );

        account account = accountRepository
                .findByAccountNumber(accountNumber)
                .orElseThrow(() ->
                        new RuntimeException("Account not found: " + accountNumber)
                );

        account.setBalance(
                account.getBalance().add(amount)
        );

        accountRepository.save(account);

        log.info(
                "Balance credited. New balance: {}",
                account.getBalance()
        );
    }

    private String generateAccountNumber() {

        String accountNumber;

        do {
            long number = secureRandom.nextLong(1_000_000_000_000L);
            accountNumber = String.format("%012d", number);

        } while (
                accountRepository.existsByAccountNumber(accountNumber)
        );

        return accountNumber;
    }

    private AccountResponse mapToResponse(account account) {

        AccountResponse response = new AccountResponse();

        response.setId(account.getId());
        response.setAccountNumber(account.getAccountNumber());
        response.setAccountHolderName(account.getAccountHolderName());
        response.setEmail(account.getEmail());
        response.setPhone(account.getPhone());
        response.setAccountType(account.getAccountType());
        response.setStatus(account.getStatus());
        response.setBalance(account.getBalance());
        response.setDailyTransectionLimit(
                account.getDailyTransectionLimit()
        );
        response.setCreateAt(account.getCreatedAt());

        return response;
    }
}