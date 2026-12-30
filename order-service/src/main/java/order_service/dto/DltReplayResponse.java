
package order_service.dto;

public record DltReplayResponse(
        String message,
        String topic,
        Integer partition,
        Long offset
) {}
