
package order_service.kafka.constants;

public final class KafkaTopics {

    public static final String ORDER_CREATED = "order-created";

    public static final String ORDER_CREATED_DLT =
            ORDER_CREATED + ".DLT";

    private KafkaTopics() {
    }
}
