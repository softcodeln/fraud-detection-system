package com.lucky.frauddetectionsystem.streams;

import com.lucky.frauddetectionsystem.models.Transaction;
import com.lucky.frauddetectionsystem.serde.TransactionSerde;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;

@Configuration
@EnableKafkaStreams
@Slf4j
public class FraudDetectionStream {
    @Value("${app.kafka.fraud-topic}")
    private String fraudTopic;
    //Create a Bean
    //Read input
    //Process input data
    //Write processed data

    @Bean
    public KStream<String, Transaction> doFraudDetection(StreamsBuilder  builder) {
        //1.Read messages from input topic.
        KStream<String, Transaction> transactionBuilder = builder.stream("transactions", Consumed.with(Serdes.String(), new TransactionSerde()));

        //2.Process the stream to detect fraudulent transactions
        transactionBuilder
                .filter((key, tx) -> tx.getAmount() > 10000)
                .peek((key, tx) -> log.warn("‼️FRAUD ALERT FOR {}", tx))
                .to(fraudTopic, Produced.with(Serdes.String(), new TransactionSerde())); //3. Write fraud stream to fraud topic.

        return transactionBuilder;
    }
}
