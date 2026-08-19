package com.rikkei.incident.controller;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.chat.prompt.ChatOptions;
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.ai.openai.OpenAiChatOptions;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;

import java.util.Optional;

@RestController
@RequestMapping("/api/v1/incident")
@CrossOrigin(origins = "*")
public class IncidentStreamController {

    private static final Logger log = LoggerFactory.getLogger(IncidentStreamController.class);

    private final ChatModel chatModel;

    public IncidentStreamController(ChatModel chatModel) {
        this.chatModel = chatModel;
    }

    /**
     * Endpoint SSE Streaming thời gian thực với Dynamic ChatOptions
     * Cấu hình X-Accel-Buffering: no ngăn Nginx buffer gói tin
     */
    @GetMapping(value = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public ResponseEntity<Flux<String>> streamIncidentAnalysis(
            @RequestParam("rawMessage") String rawMessage,
            @RequestParam(value = "temp", defaultValue = "0.5") Double temperature,
            @RequestParam(value = "maxTokens", defaultValue = "1000") Integer maxTokens,
            ServerHttpResponse response
    ) {
        log.info("[STREAM-REQUEST] Tin nhắn: '{}' | Dynamic Temp: {} | MaxTokens: {}", rawMessage, temperature, maxTokens);

        // 1. Cấu hình Dynamic ChatOptions cấp Request
        ChatOptions dynamicOptions = OpenAiChatOptions.builder()
                .withTemperature(temperature.floatValue())
                .withMaxTokens(maxTokens)
                .build();

        String systemPrompt = """
                Bạn là AI Điều phối viên Sự cố Vận tải của Hệ thống CRM Logistics.
                Hãy phân tích kỹ tin nhắn sự cố sau, đánh giá mức độ khẩn cấp, tác động tuyến đường và đưa ra hướng xử lý điều phối tức thì.
                Tin nhắn sự cố: %s
                """.formatted(rawMessage);

        Prompt prompt = new Prompt(systemPrompt, dynamicOptions);

        // 2. Khởi tạo luồng phản ứng Reactive Flux
        Flux<String> tokenStream = chatModel.stream(prompt)
                .filter(chunk -> chunk != null && chunk.getResult() != null && chunk.getResult().getOutput() != null)
                .map(chunk -> Optional.ofNullable(chunk.getResult().getOutput().getText()).orElse(""))
                .filter(text -> !text.isEmpty())
                .doOnComplete(() -> log.info("[STREAM-COMPLETE] Đã truyền toàn bộ luồng token về client thành công."))
                .doOnError(err -> log.error("[STREAM-ERROR] Lỗi luồng stream: {}", err.getMessage()));

        // 3. Trả về Response kèm Header X-Accel-Buffering: no cho Nginx Reverse Proxy
        return ResponseEntity.ok()
                .header("X-Accel-Buffering", "no")
                .header(HttpHeaders.CACHE_CONTROL, "no-cache")
                .header(HttpHeaders.CONNECTION, "keep-alive")
                .contentType(MediaType.TEXT_EVENT_STREAM)
                .body(tokenStream);
    }
}
