package com.dnclabs.banking.account.controller;

import com.dnclabs.banking.account.dto.DebitedRequest;
import com.dnclabs.banking.account.dto.DebitedResponse;
import com.dnclabs.banking.account.service.AccountEventPublisher;
import com.dnclabs.banking.events.MoneyDebited;
import org.springframework.web.bind.annotation.*;

import java.math.RoundingMode;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.ExecutionException;

@RestController
@RequestMapping("/api/accounts")
public class AccountController {

    private final AccountEventPublisher publisher;

    public AccountController(AccountEventPublisher publisher) {
        this.publisher = publisher;
    }

    @PostMapping("/{accountId}/debit")
    public DebitedResponse debit(@RequestBody DebitedRequest data, @PathVariable("accountId") String accountId) throws ExecutionException, InterruptedException {
        MoneyDebited moneyDebited = new MoneyDebited();
        moneyDebited.setOccurredAt(Instant.now());
        moneyDebited.setEventId(UUID.randomUUID().toString());
        moneyDebited.setAmount(data.getAmount().setScale(2, RoundingMode.HALF_UP));
        moneyDebited.setCurrency(data.getCurrency());
        moneyDebited.setBalanceAfter(data.getBalanceAfter().setScale(2, RoundingMode.HALF_UP));
        moneyDebited.setAccountId(accountId);
        moneyDebited.setTransferId(data.getTransferId());
        return publisher.publishDebited(moneyDebited);
    }
}
