package com.lucky.frauddetectionsystem.serde;

import com.lucky.frauddetectionsystem.models.Transaction;
import org.apache.kafka.common.serialization.Serdes;

public class TransactionSerde extends Serdes.WrapperSerde<Transaction> {
    public TransactionSerde() {
        super(new TransactionSerializer(), new TransactionDeserializer());
    }
}
