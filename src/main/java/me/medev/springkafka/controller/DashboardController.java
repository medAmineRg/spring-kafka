package me.medev.springkafka.controller;

import me.medev.springkafka.entities.PageEvent;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.cloud.stream.function.StreamBridge;
import org.springframework.web.bind.annotation.*;

import java.util.Date;
import java.util.HashMap;
import java.util.Map;

@RestController
@RequestMapping("/api")
public class DashboardController {

    @Autowired
    private StreamBridge streamBridge;

    // Manual event triggering
    @PostMapping("/events")
    public Map<String, Object> sendEvent(@RequestBody PageEvent event) {
        event.setDate(new Date());
        streamBridge.send("page-events", event);

        Map<String, Object> response = new HashMap<>();
        response.put("status", "Event sent successfully");
        response.put("event", event);
        return response;
    }

    // Health check
    @GetMapping("/health")
    public Map<String, String> health() {
        Map<String, String> response = new HashMap<>();
        response.put("status", "UP");
        response.put("message", "Website Event Dashboard is running");
        return response;
    }

    // Dashboard info
    @GetMapping("/info")
    public Map<String, Object> info() {
        Map<String, Object> response = new HashMap<>();
        response.put("app", "Website Event Dashboard");
        response.put("description", "Tracking website page visits using Kafka");
        response.put("features", new String[] {
                "Auto-generate page visit events",
                "Real-time event consumption",
                "Analytics with Kafka Streams",
                "Manual event triggering via REST API"
        });
        response.put("endpoints", new String[] {
                "POST /api/events - Send custom page event",
                "GET /api/health - Check service status",
                "GET /api/info - Get service info"
        });
        return response;
    }
}
