package com.bigdata;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapred.FileSplit;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapred.MapReduceBase;
import org.apache.hadoop.mapred.Mapper;
import org.apache.hadoop.mapred.OutputCollector;
import org.apache.hadoop.mapred.Reporter;

public class Mapper_job1 extends MapReduceBase
        implements Mapper<LongWritable, Text, Text, Text> {

    private static final int IDX_TITLE = 2;
    private static final int IDX_LIKES = 8;
    private static final int IDX_DISLIKES = 9;
    private static final int MIN_COLUMNS = 10;

    private String targetRegion = "ALL";
    private final Text outKey = new Text();
    private final Text outValue = new Text();

    @Override
    public void configure(JobConf job) {
        String configured = job.get("video.target.region", "ALL").trim().toUpperCase();
        if (!configured.isEmpty()) {
            this.targetRegion = configured;
        }
    }

    @Override
    public void map(LongWritable key, Text value,
            OutputCollector<Text, Text> output, Reporter reporter) throws IOException {

        String line = value.toString();
        if (line == null || line.trim().isEmpty()) {
            return;
        }

        if (line.startsWith("video_id,trending_date,")) {
            return;
        }

        String region = detectRegion(reporter);
        if (!"ALL".equals(targetRegion) && !targetRegion.equals(region)) {
            return;
        }

        List<String> fields = parseCsvLine(line);
        if (fields.size() < MIN_COLUMNS) {
            return;
        }

        String title = fields.get(IDX_TITLE).trim().replace("\t", " ");
        if (title.isEmpty()) {
            return;
        }

        long likes;
        long dislikes;
        try {
            likes = Long.parseLong(fields.get(IDX_LIKES).trim());
            dislikes = Long.parseLong(fields.get(IDX_DISLIKES).trim());
        } catch (NumberFormatException e) {
            return;
        }

        if (dislikes > likes) {
            outKey.set(title);
            outValue.set(region + "\t" + likes + "\t" + dislikes);
            output.collect(outKey, outValue);
        }
    }

    private String detectRegion(Reporter reporter) {
        if (reporter != null && reporter.getInputSplit() instanceof FileSplit) {
            String fileName = ((FileSplit) reporter.getInputSplit()).getPath().getName().toUpperCase();
            if (fileName.contains("US")) {
                return "US";
            }
            if (fileName.contains("GB")) {
                return "GB";
            }
            if (fileName.contains("DE")) {
                return "DE";
            }
        }
        return "UNKNOWN";
    }

    private List<String> parseCsvLine(String line) {
        List<String> tokens = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        boolean inQuotes = false;

        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);
            if (c == '"') {
                if (inQuotes && i + 1 < line.length() && line.charAt(i + 1) == '"') {
                    current.append('"');
                    i++;
                } else {
                    inQuotes = !inQuotes;
                }
            } else if (c == ',' && !inQuotes) {
                tokens.add(current.toString());
                current.setLength(0);
            } else {
                current.append(c);
            }
        }
        tokens.add(current.toString());
        return tokens;
    }
}
