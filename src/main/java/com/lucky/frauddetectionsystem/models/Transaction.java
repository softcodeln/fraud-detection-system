package com.lucky.frauddetectionsystem.models;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@AllArgsConstructor
@NoArgsConstructor
@Data
public class Transaction {
    private String transactionId;
    private String userId;
    private Double amount;
}
