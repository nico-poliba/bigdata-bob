package com.bigdata;

import java.io.IOException;
import java.util.Iterator;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapred.MapReduceBase;
import org.apache.hadoop.mapred.OutputCollector;
import org.apache.hadoop.mapred.Reducer;
import org.apache.hadoop.mapred.Reporter;

public class Reducer_job1 extends MapReduceBase
        implements Reducer<Text, Text, Text, Text> {

    private static final Text EMPTY_VALUE = new Text("");

    @Override
    public void reduce(Text key, Iterator<Text> values,
            OutputCollector<Text, Text> output, Reporter reporter) throws IOException {

        if (key == null) {
            return;
        }

        String title = key.toString().trim();
        if (title.isEmpty()) {
            return;
        }

        boolean hasValidEntry = false;

        while (values.hasNext()) {
            String raw = values.next().toString();
            String[] parts = raw.split("\t", -1);
            if (parts.length < 3) {
                continue;
            }

            try {
                long likes = Long.parseLong(parts[1].trim());
                long dislikes = Long.parseLong(parts[2].trim());
                if (dislikes > likes) {
                    hasValidEntry = true;
                }
            } catch (NumberFormatException e) {
                continue;
            }
        }

        if (hasValidEntry) {
            output.collect(new Text(title), EMPTY_VALUE);
        }
    }
}
