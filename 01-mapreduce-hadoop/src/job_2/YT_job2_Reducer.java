package yt_job_2;

import java.io.IOException;
import java.util.Iterator;
import java.util.TreeSet;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapred.MapReduceBase;
import org.apache.hadoop.mapred.OutputCollector;
import org.apache.hadoop.mapred.Reducer;
import org.apache.hadoop.mapred.Reporter;

public class YT_job2_Reducer extends MapReduceBase implements Reducer<Text, IntWritable, Text, IntWritable> {

    private int nElements = 5; // Default a 5

    private static class ChannelCount implements Comparable<ChannelCount> {
        String channel;
        int count;

        ChannelCount(String channel, int count) {
            this.channel = channel;
            this.count = count;
        }

        @Override
        public int compareTo(ChannelCount other) {
            int cmp = Integer.compare(other.count, this.count);
            if (cmp != 0) {
                return cmp;
            }
            return this.channel.compareTo(other.channel);
        }
    }

    private TreeSet<ChannelCount> top_n = new TreeSet<>();
    private OutputCollector<Text, IntWritable> savedOutput;

    @Override
    public void configure(JobConf job) {
        // Legge "yt.top.n" dal JobConf; se non presente, usa 5
        this.nElements = job.getInt("yt.top.n", 5);
    }

    @Override
    public void reduce(Text key, Iterator<IntWritable> values,
                       OutputCollector<Text, IntWritable> output,
                       Reporter reporter) throws IOException {

        this.savedOutput = output;

        int sum = 0;
        while (values.hasNext()) {
            sum += values.next().get();
        }

        top_n.add(new ChannelCount(key.toString(), sum));

        if (top_n.size() > nElements) {
            top_n.pollLast();
        }
    }

    @Override
    public void close() throws IOException {
        if (savedOutput != null) {
            for (ChannelCount item : top_n) {
                savedOutput.collect(new Text(item.channel), new IntWritable(item.count));
            }
        }
    }
}