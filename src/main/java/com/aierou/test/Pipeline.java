package com.aierou.test;

import lombok.Getter;
import lombok.RequiredArgsConstructor;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.connector.source.lib.NumberSequenceSource;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.PrintSink;

import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

// "loop unrolling"
// so instead of a feedback loop between the cache enrichment function and the api call, you could just have two
// calls to the same cache enrichment function. first
public class Pipeline {

    final static ObjectMapper objectMapper = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();

        var enrichmentFunction = new SimpleCacheEnrichmentFunction();

        var source = env
                .fromSource(new NumberSequenceSource(0L, 5L), WatermarkStrategy.noWatermarks(), "source")
                .map(TestElement::new)
                .keyBy(TestElement::getValue)
                        .process(enrichmentFunction);

        var apiProcess = source.getSideOutput(SimpleCacheEnrichmentFunction.outputTag)
                .map(testElement -> {
                    testElement.metadata.put("apiResult", UUID.randomUUID().toString());
                    return testElement;
                });

        source.union(apiProcess)
                .keyBy(TestElement::getValue)
                .process(enrichmentFunction)
                .map(objectMapper::writeValueAsString)
                .sinkTo(new PrintSink<>());

        env.execute();
    }

    @RequiredArgsConstructor
    @Getter
    public static class TestElement {
        final Long value;
        Map<String, String> metadata = new HashMap<>();
    }
}
