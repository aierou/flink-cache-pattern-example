package com.aierou.test;

import lombok.RequiredArgsConstructor;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.io.IOException;

@RequiredArgsConstructor
public abstract class CacheEnrichmentFunction<K, I, O, J> extends KeyedProcessFunction<K, I, O> {
    ValueState<J> valueState;
    private final ValueStateDescriptor<J> valueStateDescriptor;
    private final OutputTag<I> toProcessTag;


    @Override
    public void open(OpenContext openContext) throws Exception {
        super.open(openContext);
        valueState = getRuntimeContext().getState(valueStateDescriptor);
    }

    @Override
    public void processElement(I element, KeyedProcessFunction<K, I, O>.Context context, Collector<O> collector) throws Exception {
        var result = getState(element);
        if (result == null){
            context.output(toProcessTag, element);
        } else {
            processElementWithResult(element, result, context, collector);
        }
    }

    private J getState(I element) throws IOException {
        var result = valueState.value();
        if(result == null) {
            result = getStateFromElement(element);
            valueState.update(result);
        }
        return result;
    }

    public abstract void processElementWithResult(I element, J result, KeyedProcessFunction<K, I, O>.Context context, Collector<O> collector);

    public abstract J getStateFromElement(I element);
}
