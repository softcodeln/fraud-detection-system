package com.lucky.frauddetectionsystem.controller;

import com.lucky.frauddetectionsystem.models.Transaction;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Random;

@RestController
@RequiredArgsConstructor
@RequestMapping("api/fraud-detect-app")
public class FraudDetectionController {

    private final KafkaTemplate<String, Transaction> kafkaTemplate;
    @Value("${app.kafka.input-topic}")
    private String inputTopic;

    @GetMapping("/transactions")
    public void pushEvents(){
        for (int i = 1; i <= 50; i++) {
            String transactionId = "txn-" + System.currentTimeMillis() + "-" + i;
            double amount = 8000 + new Random().nextDouble() * 3000; // Random amount between 8000 and 11000
            String userId = "USER_" + i;
            Transaction transaction = new Transaction(transactionId, userId, amount);
            kafkaTemplate.send(inputTopic, transactionId, transaction);
        }
    }
}
