package com.aierou.test;

import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

@Slf4j
public class SimpleCacheEnrichmentFunction extends CacheEnrichmentFunction<Long, Pipeline.TestElement, Pipeline.TestElement, String>{
    public static OutputTag<Pipeline.TestElement> outputTag = new OutputTag<>("toProcess", TypeInformation.of(Pipeline.TestElement.class));

    public SimpleCacheEnrichmentFunction() {
        super(new ValueStateDescriptor<>("simpleEnrichmentFunction", String.class), outputTag);
    }

    @Override
    public void processElementWithResult(Pipeline.TestElement element, String result, KeyedProcessFunction<Long, Pipeline.TestElement, Pipeline.TestElement>.Context context, Collector<Pipeline.TestElement> collector) {
        element.metadata.put("processedWithApiResult", result);
        collector.collect(element);
    }

    @Override
    public String getStateFromElement(Pipeline.TestElement element) {
        return element.metadata.get("apiResult");
    }
}
