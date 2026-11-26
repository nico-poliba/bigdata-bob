package com.bigdata;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapred.MapReduceBase;
import org.apache.hadoop.mapred.Mapper;
import org.apache.hadoop.mapred.OutputCollector;
import org.apache.hadoop.mapred.Reporter;

public class Mapper_job1 extends MapReduceBase
        implements Mapper<LongWritable, Text, Text, Text> {

    private static final int IDX_VIDEO_ID = 0;
    private static final int IDX_TITLE = 2;
    private static final int IDX_CATEGORY_ID = 4;
    private static final int IDX_LIKES = 8;
    private static final int IDX_DISLIKES = 9;
    private static final int MIN_COLUMNS = 10;

    private final Text outKey = new Text();
    private final Text outValue = new Text();

    @Override
    public void map(LongWritable key, Text value,
            OutputCollector<Text, Text> output, Reporter reporter) throws IOException {

        String line = value.toString();
        if (line == null || line.trim().isEmpty()) {
            return;
        }

        // Salta la riga di intestazione del CSV
        if (line.startsWith("video_id,trending_date,")) {
            return;
        }

        List<String> fields = parseCsvLine(line);
        if (fields.size() < MIN_COLUMNS) {
            return;
        }

        String videoId = fields.get(IDX_VIDEO_ID).trim();
        String title = fields.get(IDX_TITLE).trim().replace("\t", " ");
        String categoryId = fields.get(IDX_CATEGORY_ID).trim();

        long likes;
        long dislikes;
        try {
            likes = Long.parseLong(fields.get(IDX_LIKES).trim());
            dislikes = Long.parseLong(fields.get(IDX_DISLIKES).trim());
        } catch (NumberFormatException e) {
            // Ignora righe non numeriche o malformate
            return;
        }

        if (categoryId.isEmpty() || videoId.isEmpty()) {
            return;
        }

        // Chiave: categoria del video | Valore: video_id, title, likes, dislikes
        outKey.set(categoryId);
        outValue.set(videoId + "\t" + title + "\t" + likes + "\t" + dislikes);
        output.collect(outKey, outValue);
    }

    // Parser CSV semplice che rispetta i campi racchiusi tra doppie virgolette "..."
    private List<String> parseCsvLine(String line) {
        List<String> tokens = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        boolean inQuotes = false;

        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);
            if (c == '"') {
                // Gestisce eventuali doppie virgolette escapate ("") dentro un campo virgolettato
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
