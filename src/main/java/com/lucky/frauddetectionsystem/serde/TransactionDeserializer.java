package com.lucky.frauddetectionsystem.serde;

import com.lucky.frauddetectionsystem.models.Transaction;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Deserializer;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

public class TransactionDeserializer implements Deserializer<Transaction> {
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public Transaction deserialize(String topic, byte[] bytes) {
        try {
            return objectMapper.readValue(bytes, Transaction.class);
        } catch (JacksonException e) {
            throw new SerializationException("Error in deserializing Transaction.",e);
        }
    }
}
