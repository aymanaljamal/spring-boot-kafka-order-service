
package order_service.controller;

import org.apache.kafka.clients.producer.RecordMetadata;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import order_service.dto.DltReplayRequest;
import order_service.dto.DltReplayResponse;
import order_service.kafka.service.DltReplayService;

@RestController
@RequestMapping("/api/dlt")
@RequiredArgsConstructor
@Slf4j
public class DltReplayController {

    private final DltReplayService dltReplayService;

    @PostMapping("/replay")
    public ResponseEntity<DltReplayResponse> replay(
            @Valid @RequestBody DltReplayRequest request
    ) {

        RecordMetadata metadata = dltReplayService.replay(
                request.payload(),
                request.originalPartition()
        ).join().getRecordMetadata();

        DltReplayResponse response = new DltReplayResponse(
                "Message replayed successfully",
                metadata.topic(),
                metadata.partition(),
                metadata.offset()
        );

        log.info(
                "DLT message replayed to topic={}, partition={}, offset={}",
                metadata.topic(),
                metadata.partition(),
                metadata.offset()
        );

        return ResponseEntity
                .status(HttpStatus.OK)
                .body(response);
    }
}
