package com.dnclabs.banking.account.dto;

import lombok.Data;

@Data
public class DebitedResponse {
    private int partition;
    private long offset;

    public static DebitedResponse builder(int partition, long offset) {
        DebitedResponse debitedResponse = new DebitedResponse();
        debitedResponse.setOffset(offset);
        debitedResponse.setPartition(partition);
        return debitedResponse;
    }
}
