
package order_service.kafka.consumer;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Component;

import lombok.extern.slf4j.Slf4j;
import order_service.kafka.constants.KafkaTopics;

@Component
@Slf4j
public class OrderDltConsumer {

   @KafkaListener(
        topics = KafkaTopics.ORDER_CREATED_DLT,
        groupId = "order-dlt-test-group"
)
    public void consume(ConsumerRecord<String, String> record) {

        log.error("========== DEAD LETTER MESSAGE ==========");

        // Original message
        log.error("Message: {}", record.value());

        // Current DLT information
        log.error("DLT Topic: {}", record.topic());
        log.error("DLT Partition: {}", record.partition());
        log.error("DLT Offset: {}", record.offset());

        // Original message information
        log.error(
                "Original Topic: {}",
                getStringHeader(record, KafkaHeaders.DLT_ORIGINAL_TOPIC)
        );

        log.error(
                "Original Partition: {}",
                getIntHeader(record, KafkaHeaders.DLT_ORIGINAL_PARTITION)
        );

        log.error(
                "Original Offset: {}",
                getLongHeader(record, KafkaHeaders.DLT_ORIGINAL_OFFSET)
        );

        // Exception information
        log.error(
                "Exception Class: {}",
                getStringHeader(record, KafkaHeaders.DLT_EXCEPTION_FQCN)
        );

        log.error(
                "Exception Message: {}",
                getStringHeader(record, KafkaHeaders.DLT_EXCEPTION_MESSAGE)
        );

        log.error("=========================================");
    }

    private String getStringHeader(
            ConsumerRecord<String, String> record,
            String headerName
    ) {
        Header header = record.headers().lastHeader(headerName);

        if (header == null) {
            return "Not available";
        }

        return new String(
                header.value(),
                StandardCharsets.UTF_8
        );
    }

    private Integer getIntHeader(
            ConsumerRecord<String, String> record,
            String headerName
    ) {
        Header header = record.headers().lastHeader(headerName);

        if (header == null || header.value().length != Integer.BYTES) {
            return null;
        }

        return ByteBuffer.wrap(header.value()).getInt();
    }

    private Long getLongHeader(
            ConsumerRecord<String, String> record,
            String headerName
    ) {
        Header header = record.headers().lastHeader(headerName);

        if (header == null || header.value().length != Long.BYTES) {
            return null;
        }

        return ByteBuffer.wrap(header.value()).getLong();
    }
}
