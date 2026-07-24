package com.dnclabs.banking.account.controller;

import com.dnclabs.banking.account.dto.DebitedRequest;
import com.dnclabs.banking.account.service.AccountEventPublisher;
import com.dnclabs.banking.events.MoneyDebited;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import java.math.RoundingMode;
import java.time.Instant;
import java.util.UUID;

@RestController
@RequestMapping("/api/accounts")
public class AccountController {

    private final AccountEventPublisher publisher;

    public AccountController(AccountEventPublisher publisher) {
        this.publisher = publisher;
    }

    @PostMapping("/{accountId}/debit")
    public ResponseEntity<String> debit(@RequestBody DebitedRequest data, @PathVariable("accountId") String accountId) {
        MoneyDebited moneyDebited = new MoneyDebited();
        moneyDebited.setOccurredAt(Instant.now());
        moneyDebited.setEventId(UUID.randomUUID().toString());
        moneyDebited.setAmount(data.getAmount().setScale(2, RoundingMode.HALF_UP));
        moneyDebited.setCurrency(data.getCurrency());
        moneyDebited.setBalanceAfter(data.getBalanceAfter().setScale(2, RoundingMode.HALF_UP));
        moneyDebited.setAccountId(accountId);
        moneyDebited.setTransferId(data.getTransferId());
        publisher.publishDebited(moneyDebited);
        return ResponseEntity.status(202).body("đã nhận, đang xử lý");
    }
}
