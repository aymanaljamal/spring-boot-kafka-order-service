
package order_service.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

public record DltReplayRequest(

        @NotBlank(message = "Payload is required")
        String payload,

        @NotNull(message = "Original partition is required")
        @Min(value = 0, message = "Partition cannot be negative")
        @Max(value = 2, message = "Partition must be between 0 and 2")
        Integer originalPartition

) {}
