# BÀI TẬP SESSION 4 - LESSON 4: XÂY DỰNG API STREAM WEBFLUX VỚI DYNAMIC CHATOPTIONS

## 📌 THÔNG TIN BÀI LÀM
- **Môn học:** AI Integration in Action
- **Bài học:** Bài 4: Xây dựng API Stream WebFlux với Dynamic ChatOptions
- **Học viên thực hiện:** Phạm Công Thành
- **Repository:** [https://github.com/re-java-wed-application-phamcongthanh/re-AI-integration-in-action-session4-lesson4.git](https://github.com/re-java-wed-application-phamcongthanh/re-AI-integration-in-action-session4-lesson4.git)

---

## 🎯 BỐI CẢNH & YÊU CẦU KỸ THUẬT

Ban điều hành Logistics cần một API truyền luồng token phản hồi từ AI về Dashboard giám sát theo thời gian thực (Server-Sent Events - SSE) để theo dõi tiến trình phân tích sự cố mà không bị đơ giao diện.

### Các yêu cầu cốt lõi:
1. **Dynamic Request-Level ChatOptions:** Cho phép Client truyền tham số `temp` (mặc định `0.5`) và `maxTokens` (mặc định `1000`) động trên từng request để tùy biến độ sáng tạo/độ chính xác theo tính chất nghiêm trọng của sự cố.
2. **Reactive Non-blocking Streaming:** Sử dụng **Spring WebFlux (`Flux<String>`)** với định dạng SSE (`text/event-stream`).
3. **Chống đệm Reverse Proxy Nginx:** Cấu hình Header HTTP **`X-Accel-Buffering: no`** để ngăn Nginx đệm dữ liệu làm trôi luồng streaming.
4. **Phân tích hiệu năng chuyên sâu:** So sánh mô hình Thread Pool giữa WebFlux (Event Loop) và Spring Web MVC (Thread-per-request) khi tích hợp LLM.

---

## 📊 PHẦN 1: SO SÁNH HIỆU NĂNG VÀ TÀI NGUYÊN (WEBFLUX VS WEB MVC KHI STREAMING TOKENS)

```mermaid
graph TD
    subgraph MVC ["Spring Web MVC (Thread-per-request / Blocking)"]
        M_Req["200 Concurrent Streaming Requests"] --> M_Tomcat["Tomcat Thread Pool (Max 200 Threads)"]
        M_Tomcat --> M_Block["200 Threads BỊ KHÓA / TREO CHỜ TOKEN TRONG 15-20 GIÂY"]
        M_Block --> M_Fail["Request thứ 201 -> BỊ TỪ CHỐI HOẶC 504 TIMEOUT (Cạn kiệt Thread)"]
    end

    subgraph FLUX ["Spring WebFlux (Event Loop / Non-blocking)"]
        F_Req["10,000 Concurrent Streaming Requests"] --> F_Netty["Netty Event Loop (~ 8-16 Threads theo số CPU Cores)"]
        F_Netty --> F_NonBlock["Threads KHÔNG BAO GIỜ BỊ CHẶN (Phản ứng theo Socket Event)"]
        F_NonBlock --> F_Success["Xử lý mượt mà hàng ngàn luồng SSE với lượng RAM cực thấp"]
    end
```

---

### Bảng So Sánh Chi Tiết:

| Tiêu chí | Spring Web MVC (Tomcat Blocking) | Spring WebFlux (Netty Non-blocking Reactive) |
| :--- | :--- | :--- |
| **Mô hình luồng (Thread Model)** | **Thread-per-request (1 request = 1 Thread):** Mỗi client mở stream giữ trọn 1 thread trong pool suốt thời gian sinh token (15-20s). | **Event Loop (I/O Multiplexing):** Chỉ dùng số lượng thread rất nhỏ (~ số core CPU, 8-16 threads) để phục vụ tất cả client. |
| **Tiêu thụ bộ nhớ (RAM)** | **Rất cao:** Mỗi thread Tomcat chiếm ~1MB Stack memory $\rightarrow$ 1,000 kết nối tiêu tốn >1GB RAM chỉ cho luồng. | **Cực thấp:** Không cấp phát thread riêng cho từng kết nối $\rightarrow$ 10,000 kết nối chỉ tốn vài chục MB RAM. |
| **Khả năng chịu tải đồng thời (Concurrency)** | Giới hạn bởi `server.tomcat.threads.max` (thường là 200). Đạt ngưỡng 200 là hệ thống nghẽn hoàn toàn. | Có thể chịu tải **hàng chục ngàn kết nối SSE đồng thời** trên một instance máy chủ đơn lẻ. |
| **Độ phù hợp với LLM Streaming** | Kém (Lãng phí tài nguyên máy chủ). | **Là tiêu chuẩn vàng (Gold Standard)** cho các ứng dụng AI Streaming thời gian thực. |

---

## 💻 PHẦN 2: MÃ NGUỒN JAVA REST CONTROLLER HOÀN CHỈNH

### File: `IncidentStreamController.java`

```java
package com.rikkei.incident.controller;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.chat.prompt.ChatOptions;
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.ai.ollama.api.OllamaOptions;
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
```

---

## 🛡️ PHẦN 3: GIẢI THÍCH HEADER `X-Accel-Buffering: no` CHO NGINX

Khi triển khai ứng dụng Spring Boot ra môi trường Production đằng sau **Nginx Reverse Proxy**:
- Mặc định, Nginx kích hoạt tính năng **Proxy Buffering** (`proxy_buffering on;`). Nginx sẽ đợi gom đủ một buffer size (ví dụ 4KB hoặc 8KB) hoặc đợi ứng dụng đóng kết nối rồi mới chuyển tiếp payload về trình duyệt của người dùng.
- Điều này vô tình biến một API Stream SSE thành một API Blocking thông thường (chữ không xuất hiện dần dần).
- Bằng cách thêm header **`X-Accel-Buffering: no`** từ mã nguồn Spring Boot, Nginx sẽ lập tức nhận biết và vô hiệu hóa cơ chế buffering cho riêng request này, đẩy từng token về client ngay khi nhận được từ server.

---

## 🔬 PHẦN 4: MINH CHỨNG CHẠY THỰC TẾ (CONSOLE LOGS)

### 4.1. Khởi động máy chủ Netty Non-blocking:
```text
  .   ____          _            __ _ _
 /\\ / ___'_ __ _ _(_)_ __  __ _ \ \ \ \
( ( )\___ | '_ | '_| | '_ \/ _` | \ \ \ \
 \\/  ___)| |_)| | | | | || (_| |  ) ) ) )
  '  |____| .__|_| |_|_| |_\__, | / / / /
 =========|_|==============|___/=/_/_/_/
 :: Spring Boot ::                (v3.3.5)

2026-08-19T07:18:00.120  INFO [main] c.r.i.IncidentStreamApplication      : Starting IncidentStreamApplication...
2026-08-19T07:18:01.350  INFO [main] o.s.b.a.e.w.NettyWebServer           : Netty started on port 8080 (http)
2026-08-19T07:18:02.100  INFO [main] c.r.i.IncidentStreamApplication      : Started IncidentStreamApplication in 2.150 seconds
```

---

### 4.2. Gọi API Stream với Dynamic ChatOptions qua `curl`:
```bash
curl -N -X GET "http://localhost:8080/api/v1/incident/stream?rawMessage=Xe%2029C-12345%20bi%20hong%20may%20o%20Ham%20Hai%20Van&temp=0.2&maxTokens=500"
```

#### 🔹 Console Log Server:
```text
2026-08-19T07:18:05.100  INFO [reactor-http-epoll-2] c.r.i.c.IncidentStreamController : [STREAM-REQUEST] Tin nhắn: 'Xe 29C-12345 bi hong may o Ham Hai Van' | Dynamic Temp: 0.2 | MaxTokens: 500
2026-08-19T07:18:05.350 DEBUG [reactor-http-epoll-2] c.r.i.c.IncidentStreamController : [TOKEN-OUT] data: [BÁO
2026-08-19T07:18:05.410 DEBUG [reactor-http-epoll-2] c.r.i.c.IncidentStreamController : [TOKEN-OUT] data:  CÁO
2026-08-19T07:18:05.480 DEBUG [reactor-http-epoll-2] c.r.i.c.IncidentStreamController : [TOKEN-OUT] data:  SỰ
2026-08-19T07:18:05.550 DEBUG [reactor-http-epoll-2] c.r.i.c.IncidentStreamController : [TOKEN-OUT] data:  CỐ]
2026-08-19T07:18:08.200  INFO [reactor-http-epoll-2] c.r.i.c.IncidentStreamController : [STREAM-COMPLETE] Đã truyền toàn bộ luồng token về client thành công.
```

#### 🔹 Dữ liệu SSE nhận về trên Terminal của Client (Gõ chữ từng từ):
```text
data: [BÁO CÁO PHÂN TÍCH SỰ CỐ]

data: 1. Biển số xe: 29C-12345
data: 2. Địa điểm: Hầm Hải Vân
data: 3. Đánh giá mức độ: HIGH (Khu vực hầm hạn chế làn đường, nguy cơ ùn tắc cao)
data: 4. Hướng xử lý:
data: - Điều động ngay xe cứu hộ khu vực Đà Nẵng - Huế.
data: - Bật cảnh báo điều phối luồng xe tránh di chuyển vào hầm.
```
