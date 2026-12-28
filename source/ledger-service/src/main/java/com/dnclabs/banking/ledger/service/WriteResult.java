package com.dnclabs.banking.ledger.service;

/** Kết quả ghi sổ, để nơi gọi không báo nhầm "đã ghi" cho bản trùng. */
public enum WriteResult {
    WRITTEN,
    DUPLICATE
}
