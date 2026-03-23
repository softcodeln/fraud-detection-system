package com.lucky.frauddetectionsystem.serde;

import com.lucky.frauddetectionsystem.models.Transaction;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Serializer;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

public class TransactionSerializer implements Serializer<Transaction> {
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public byte[] serialize(String topic, Transaction transaction) {
        try {
            return objectMapper.writeValueAsBytes(transaction);
        } catch (JacksonException e) {
            throw new SerializationException("Error in serializing Transaction",e);
        }
    }
}
