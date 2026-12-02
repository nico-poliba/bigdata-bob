package com.bigdata;

import java.io.IOException;
import java.util.Iterator;

import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapred.MapReduceBase;
import org.apache.hadoop.mapred.OutputCollector;
import org.apache.hadoop.mapred.Reducer;
import org.apache.hadoop.mapred.Reporter;

public class Reducer_job1 extends MapReduceBase
        implements Reducer<Text, NullWritable, Text, NullWritable> {

    public enum ReduceCounters {
        REDUCE_UNIQUE_TITLES_EMITTED
    }

    private final Text outKey = new Text();

    @Override
    public void reduce(Text key, Iterator<NullWritable> values,
                       OutputCollector<Text, NullWritable> output,
                       Reporter reporter) throws IOException {

        if (key == null || values == null || !values.hasNext()) {
            return;
        }

        String title = key.toString().trim();
        if (title.isEmpty()) {
            return;
        }

        if (reporter != null) {
            reporter.incrCounter(ReduceCounters.REDUCE_UNIQUE_TITLES_EMITTED, 1L);
        }

        outKey.set(title);
        output.collect(outKey, NullWritable.get());
    }
}
