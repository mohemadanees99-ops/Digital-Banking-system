package com.banking.accountservice.repository;

import com.banking.accountservice.entity.account;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;

public interface AccountRepository extends JpaRepository<account, String> {

     boolean existsByEmail(String email);

     boolean existsByAccountNumber(String accountNumber);

     Optional<account> findByAccountNumber(String accountNumber);
}