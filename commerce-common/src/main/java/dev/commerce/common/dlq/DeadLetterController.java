package dev.commerce.common.dlq;

import dev.commerce.common.dlq.DeadLetterAdmin.DeadLetter;
import dev.commerce.common.dlq.DeadLetterAdmin.ReplayResult;
import dev.commerce.common.dlq.DeadLetterAdmin.TopicSummary;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/**
 * Operator endpoints, present on every service:
 * <pre>
 *   GET  /admin/dlq                                   dead-letter topics of this service + message counts
 *   GET  /admin/dlq/{topic}?limit=50                  messages with exception class/message and payload
 *   POST /admin/dlq/{topic}/replay                    replay every message to the source topic
 *   POST /admin/dlq/{topic}/replay/{partition}/{offset}  replay one message
 * </pre>
 * Admin-only in a real deployment (network policy / auth); left open here for the demo.
 */
@RestController
@RequestMapping("/admin/dlq")
public class DeadLetterController {

    private final DeadLetterAdmin admin;

    public DeadLetterController(DeadLetterAdmin admin) {
        this.admin = admin;
    }

    @GetMapping
    public List<TopicSummary> topics() {
        return admin.listTopics();
    }

    @GetMapping("/{topic}")
    public List<DeadLetter> messages(@PathVariable String topic, @RequestParam(defaultValue = "50") int limit) {
        return admin.read(topic, Math.min(Math.max(limit, 1), 1000));
    }

    @PostMapping("/{topic}/replay")
    public ReplayResult replayAll(@PathVariable String topic) {
        return admin.replay(topic, null, null);
    }

    @PostMapping("/{topic}/replay/{partition}/{offset}")
    public ReplayResult replayOne(@PathVariable String topic, @PathVariable int partition, @PathVariable long offset) {
        return admin.replay(topic, partition, offset);
    }

    @ExceptionHandler(IllegalArgumentException.class)
    ProblemDetail badRequest(IllegalArgumentException ex) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, ex.getMessage());
    }
}
