package com.bigdata;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapred.MapReduceBase;
import org.apache.hadoop.mapred.Mapper;
import org.apache.hadoop.mapred.OutputCollector;
import org.apache.hadoop.mapred.Reporter;

public class Mapper_job1 extends MapReduceBase
        implements Mapper<LongWritable, Text, Text, NullWritable> {

    public enum StatsCounter {
        RECORDS_READ,
        VALID_RECORDS,
        DISCARDED_RECORDS,
        RECORDS_US,
        RECORDS_GB,
        RECORDS_DE,
        RECORDS_CA,
        RECORDS_FR,
        RECORDS_RU,
        RECORDS_MX,
        RECORDS_KR,
        RECORDS_JP,
        RECORDS_IN,
        RECORDS_UNKNOWN
    }

    private static final Set<String> ALL_REGIONS = Collections.unmodifiableSet(
            new HashSet<>(Arrays.asList("US", "GB", "DE", "CA", "FR", "RU", "MX", "KR", "JP", "IN"))
    );

    // Es. USvideos.csv, GB_trending_...csv, DE-videos.csv
    private static final Pattern REGION_FILE_PATTERN = Pattern.compile(
            "(?:^|[^A-Z])(US|GB|DE|CA|FR|RU|MX|KR|JP|IN)(?:VIDEOS|[_-]|\\.CSV|$)"
    );

    private Set<String> allowedRegions;
    private String region = "UNKNOWN";
    private final Text outKey = new Text();

    @Override
    public void configure(JobConf job) {
        String rawFilter = job.get("yt.target.region", "ALL").trim().toUpperCase(Locale.ROOT);
        this.allowedRegions = parseRegionFilter(rawFilter);

        String inputFile = job.get("map.input.file", "");
        this.region = detectRegionFromPath(inputFile);
    }

    private Set<String> parseRegionFilter(String filter) {
        if (filter.isEmpty() || "ALL".equals(filter) || "10".equals(filter)) {
            return ALL_REGIONS;
        }
        if ("3".equals(filter)) {
            return new HashSet<>(Arrays.asList("US", "GB", "DE"));
        }
        if ("6".equals(filter)) {
            return new HashSet<>(Arrays.asList("US", "GB", "DE", "CA", "FR", "RU"));
        }
        Set<String> selected = new HashSet<>();
        for (String token : filter.split("[,;\\s]+")) {
            String reg = token.trim().toUpperCase(Locale.ROOT);
            if (ALL_REGIONS.contains(reg)) {
                selected.add(reg);
            }
        }
        return selected.isEmpty() ? ALL_REGIONS : selected;
    }

    @Override
    public void map(LongWritable key, Text value,
                    OutputCollector<Text, NullWritable> output,
                    Reporter reporter) throws IOException {

        reporter.incrCounter(StatsCounter.RECORDS_READ, 1);

        String line = value.toString();
        if (line.isEmpty() || line.startsWith("video_id,")) {
            reporter.incrCounter(StatsCounter.DISCARDED_RECORDS, 1);
            return;
        }

        List<String> cols = parseCsvLine(line);
        if (cols.size() < 10) {
            reporter.incrCounter(StatsCounter.DISCARDED_RECORDS, 1);
            return;
        }

        String title = normalizeTitle(cols.get(2));
        if (title.isEmpty()) {
            reporter.incrCounter(StatsCounter.DISCARDED_RECORDS, 1);
            return;
        }

        long likes;
        long dislikes;
        try {
            likes = Long.parseLong(cols.get(8).trim());
            dislikes = Long.parseLong(cols.get(9).trim());
        } catch (NumberFormatException e) {
            reporter.incrCounter(StatsCounter.DISCARDED_RECORDS, 1);
            return;
        }

        if (dislikes <= likes) {
            reporter.incrCounter(StatsCounter.DISCARDED_RECORDS, 1);
            return;
        }

        incrementRegionCounter(region, reporter);

        if (!allowedRegions.contains(region)) {
            reporter.incrCounter(StatsCounter.DISCARDED_RECORDS, 1);
            return;
        }

        reporter.incrCounter(StatsCounter.VALID_RECORDS, 1);
        outKey.set(title);
        output.collect(outKey, NullWritable.get());
    }

    private static List<String> parseCsvLine(String line) {
        List<String> fields = new ArrayList<>(16);
        StringBuilder current = new StringBuilder();
        boolean inQuotes = false;

        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);
            if (inQuotes) {
                if (c == '"') {
                    if (i + 1 < line.length() && line.charAt(i + 1) == '"') {
                        current.append('"');
                        i++;
                    } else {
                        inQuotes = false;
                    }
                } else {
                    current.append(c);
                }
            } else {
                if (c == '"') {
                    inQuotes = true;
                } else if (c == ',') {
                    fields.add(current.toString());
                    current.setLength(0);
                } else {
                    current.append(c);
                }
            }
        }
        fields.add(current.toString());
        return fields;
    }

    private static String normalizeTitle(String rawTitle) {
        if (rawTitle == null) {
            return "";
        }
        String cleaned = rawTitle.replace("\"", "").replaceAll("\\s+", " ").trim();
        if (cleaned.isEmpty()) {
            return "";
        }
        boolean hasLetterOrDigit = false;
        for (int i = 0; i < cleaned.length(); i++) {
            if (Character.isLetterOrDigit(cleaned.charAt(i))) {
                hasLetterOrDigit = true;
                break;
            }
        }
        return hasLetterOrDigit ? cleaned : "";
    }

    private static String detectRegionFromPath(String path) {
        if (path == null || path.isEmpty()) {
            return "UNKNOWN";
        }
        int lastSlash = Math.max(path.lastIndexOf('/'), path.lastIndexOf('\\'));
        String fileName = (lastSlash >= 0) ? path.substring(lastSlash + 1) : path;
        Matcher matcher = REGION_FILE_PATTERN.matcher(fileName.toUpperCase(Locale.ROOT));
        if (matcher.find()) {
            String candidate = matcher.group(1);
            if (ALL_REGIONS.contains(candidate)) {
                return candidate;
            }
        }
        return "UNKNOWN";
    }

    private static void incrementRegionCounter(String reg, Reporter reporter) {
        switch (reg) {
            case "US": reporter.incrCounter(StatsCounter.RECORDS_US, 1); break;
            case "GB": reporter.incrCounter(StatsCounter.RECORDS_GB, 1); break;
            case "DE": reporter.incrCounter(StatsCounter.RECORDS_DE, 1); break;
            case "CA": reporter.incrCounter(StatsCounter.RECORDS_CA, 1); break;
            case "FR": reporter.incrCounter(StatsCounter.RECORDS_FR, 1); break;
            case "RU": reporter.incrCounter(StatsCounter.RECORDS_RU, 1); break;
            case "MX": reporter.incrCounter(StatsCounter.RECORDS_MX, 1); break;
            case "KR": reporter.incrCounter(StatsCounter.RECORDS_KR, 1); break;
            case "JP": reporter.incrCounter(StatsCounter.RECORDS_JP, 1); break;
            case "IN": reporter.incrCounter(StatsCounter.RECORDS_IN, 1); break;
            default:   reporter.incrCounter(StatsCounter.RECORDS_UNKNOWN, 1); break;
        }
    }
}
