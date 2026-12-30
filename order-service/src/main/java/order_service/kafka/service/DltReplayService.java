
package order_service.kafka.service;

import java.util.concurrent.CompletableFuture;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import order_service.kafka.constants.KafkaTopics;

@Service
@RequiredArgsConstructor
@Slf4j
public class DltReplayService {

    private final KafkaTemplate<String, String> kafkaTemplate;

    public CompletableFuture<SendResult<String, String>> replay(
            String payload,
            Integer originalPartition
    ) {

        if (payload == null || payload.isBlank()) {
            throw new IllegalArgumentException(
                    "Cannot replay an empty message"
            );
        }

        return kafkaTemplate.send(
                KafkaTopics.ORDER_CREATED,
                originalPartition,
                null,
                payload
        );
    }
}
