package com.gridstabilizer.messaging;

import org.apache.kafka.common.header.Headers;
import org.slf4j.MDC;

import java.nio.charset.StandardCharsets;

public final class CorrelationId {

    public static final String HEADER_KEY = "X-Correlation-Id";
    public static final String MDC_KEY = "correlationId";

    private CorrelationId() {}

    public static void writeToHeaders(Headers headers, String correlationId) {
        headers.add(HEADER_KEY, correlationId.getBytes(StandardCharsets.UTF_8));
    }

    public static String readFromHeaders(Headers headers) {
        var header = headers.lastHeader(HEADER_KEY);
        if (header == null) {
            return null;
        }
        return new String(header.value(), StandardCharsets.UTF_8);
    }

    public static void setInMdc(String correlationId) {
        if (correlationId != null) {
            MDC.put(MDC_KEY, correlationId);
        }
    }

    public static void clearMdc() {
        MDC.remove(MDC_KEY);
    }
}
