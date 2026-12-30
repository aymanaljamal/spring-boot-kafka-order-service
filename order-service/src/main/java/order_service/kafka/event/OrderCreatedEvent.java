
package order_service.kafka.event;

import java.math.BigDecimal;
import java.time.LocalDateTime;

public record OrderCreatedEvent(
        Long eventId,
        Long orderId,
        String customerName,
        BigDecimal totalAmount,
        LocalDateTime createdAt
) {}
