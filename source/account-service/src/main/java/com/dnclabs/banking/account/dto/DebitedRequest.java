package com.dnclabs.banking.account.dto;

import lombok.Data;
import java.math.BigDecimal;

@Data

public class DebitedRequest {
    private BigDecimal amount;
    private String currency;
    private String transferId;
    private String eventId;
    private BigDecimal balanceAfter;
}
