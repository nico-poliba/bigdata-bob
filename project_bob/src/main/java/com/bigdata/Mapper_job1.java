package com.bigdata;

import java.io.IOException;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapred.FileSplit;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapred.MapReduceBase;
import org.apache.hadoop.mapred.Mapper;
import org.apache.hadoop.mapred.OutputCollector;
import org.apache.hadoop.mapred.Reporter;

public class Mapper_job1 extends MapReduceBase implements Mapper<LongWritable, Text, Text, Text> {

    public enum BenchmarkCounters {
        MAP_RECORDS_READ,
        MAP_VALID_DISLIKES_GT_LIKES,
        MAP_DISCARDED_LIKES_GE_DISLIKES,
        MAP_REGION_US,
        MAP_REGION_GB,
        MAP_REGION_DE
    }

    private String targetRegion = "ALL";
    private final Text outKey = new Text();
    private final Text outValue = new Text();

    @Override
    public void configure(JobConf job) {
        String configured = job.get("yt.target.region", "ALL").trim().toUpperCase();
        if (!configured.isEmpty()) {
            this.targetRegion = configured;
        }
    }

    @Override
    public void map(LongWritable key, Text value,
                    OutputCollector<Text, Text> output,
                    Reporter reporter) throws IOException {

        String line = value.toString();

        // 1. Saltiamo la riga di intestazione (header) ed eventuali righe vuote
        if (line.isEmpty() || line.startsWith("video_id,")) {
            return;
        }

        // 2. Rileviamo la regione dal nome del file (se disponibile) e applichiamo eventuale filtro
        String region = detectRegion(reporter);
        if (!"ALL".equals(targetRegion) && !targetRegion.equals(region)) {
            return;
        }

        // 3. Automa per estrarre:
        //    colIndex 1 -> trending_date
        //    colIndex 2 -> title
        //    colIndex 8 -> likes
        //    colIndex 9 -> dislikes
        boolean inQuotes = false;
        int colIndex = 0;
        StringBuilder trendingDate = new StringBuilder();
        StringBuilder titleSb = new StringBuilder();
        StringBuilder likesSb = new StringBuilder();
        StringBuilder dislikesSb = new StringBuilder();

        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);

            if (c == '"') {
                if (inQuotes && i + 1 < line.length() && line.charAt(i + 1) == '"') {
                    if (colIndex == 2) {
                        titleSb.append('"');
                    }
                    i++;
                } else {
                    inQuotes = !inQuotes;
                }
            } else if (c == ',' && !inQuotes) {
                colIndex++;
                if (colIndex > 9) {
                    break; // Abbiamo già tutto ciò che serve
                }
            } else if (colIndex == 1) {
                trendingDate.append(c);
            } else if (colIndex == 2) {
                titleSb.append(c);
            } else if (colIndex == 8) {
                likesSb.append(c);
            } else if (colIndex == 9) {
                dislikesSb.append(c);
            }
        }

        // 4. Controllo anti-righe spezzate su trending_date (XX.XX.XX)
        String dateStr = trendingDate.toString().trim();
        if (!dateStr.matches("\\d{2}\\.\\d{2}\\.\\d{2}")) {
            return;
        }

        if (reporter != null) {
            reporter.incrCounter(BenchmarkCounters.MAP_RECORDS_READ, 1L);
            if ("US".equals(region)) {
                reporter.incrCounter(BenchmarkCounters.MAP_REGION_US, 1L);
            } else if ("GB".equals(region)) {
                reporter.incrCounter(BenchmarkCounters.MAP_REGION_GB, 1L);
            } else if ("DE".equals(region)) {
                reporter.incrCounter(BenchmarkCounters.MAP_REGION_DE, 1L);
            }
        }

        String title = titleSb.toString().trim().replace("\t", " ");
        if (title.isEmpty()) {
            return;
        }

        long likes;
        long dislikes;
        try {
            likes = Long.parseLong(likesSb.toString().trim());
            dislikes = Long.parseLong(dislikesSb.toString().trim());
        } catch (NumberFormatException e) {
            return;
        }

        // 5. Filtro principale: dislikes > likes
        if (dislikes > likes) {
            if (reporter != null) {
                reporter.incrCounter(BenchmarkCounters.MAP_VALID_DISLIKES_GT_LIKES, 1L);
            }
            outKey.set(title);
            outValue.set(region + "\t" + likes + "\t" + dislikes);
            output.collect(outKey, outValue);
        } else if (reporter != null) {
            reporter.incrCounter(BenchmarkCounters.MAP_DISCARDED_LIKES_GE_DISLIKES, 1L);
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
}
