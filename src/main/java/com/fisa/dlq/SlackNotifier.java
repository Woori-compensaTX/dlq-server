package com.fisa.dlq;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.http.*;
import org.springframework.web.client.RestTemplate;
import org.springframework.stereotype.Component;
import java.util.HashMap;
import java.util.Map;

@Component
public class SlackNotifier {

    // 실제 발급받은 Webhook URL을 여기에!
    private static final String WEBHOOK_URL = "https://hooks.slack.com/services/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";

    public void sendSlackMessage(String text) {
        try {
            RestTemplate restTemplate = new RestTemplate();

            // text를 안전하게 JSON으로 감쌈 (ObjectMapper 활용)
            Map<String, String> payloadMap = new HashMap<>();
            payloadMap.put("text", text);
            ObjectMapper mapper = new ObjectMapper();
            String payload = mapper.writeValueAsString(payloadMap);

            HttpHeaders headers = new HttpHeaders();
            headers.setContentType(MediaType.APPLICATION_JSON);
            HttpEntity<String> request = new HttpEntity<>(payload, headers);
            restTemplate.postForEntity(WEBHOOK_URL, request, String.class);
        } catch (Exception e) {
            System.err.println("[SLACK-NOTIFIER ERROR] " + e.getMessage());
        }
    }
}
