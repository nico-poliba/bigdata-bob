package CategoryAvg;

import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.input.FileSplit;

import java.io.BufferedReader;
import java.io.FileReader;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class CategoryAvgMapper extends Mapper<LongWritable, Text, Text, LongWritable> {

    private final Map<String, String> categoryMap = new HashMap<>();
    private String regionPrefix = "UNKNOWN";

    // Regex per CSV standard (gestisce campi tra virgolette contenenti virgole)
    private static final Pattern CSV_PATTERN = Pattern.compile("\"([^\"]*)\"|([^,]+)");

    @Override
    protected void setup(Context context) throws IOException, InterruptedException {
        FileSplit fileSplit = (FileSplit) context.getInputSplit();
        Path filePath = fileSplit.getPath();
        String fileName = filePath.getName();

        // Estrae il prefisso regione (es. US, GB, DE) dal nome del file CSV
        if (fileName.length() >= 2) {
            regionPrefix = fileName.substring(0, 2).toUpperCase();
        }

        // Carica il corrispondente <REGION>_category_id.json se presente in DistributedCache o nella stessa cartella
        Path[] cacheFiles = context.getLocalCacheFiles();
        if (cacheFiles != null) {
            for (Path cachePath : cacheFiles) {
                if (cachePath.getName().startsWith(regionPrefix) && cachePath.getName().endsWith(".json")) {
                    loadCategoriesFromJson(cachePath.toString());
                }
            }
        }
    }

    private void loadCategoriesFromJson(String jsonFilePath) {
        try (BufferedReader br = new BufferedReader(new FileReader(jsonFilePath))) {
            StringBuilder sb = new StringBuilder();
            String line;
            while ((line = br.readLine()) != null) {
                sb.append(line);
            }
            String content = sb.toString();

            // Estrae coppie "id": "..." e "title": "..." da ciascun item JSON
            Pattern itemPattern = Pattern.compile("\"id\"\\s*:\\s*\"([^\"]+)\".*?\"title\"\\s*:\\s*\"([^\"]+)\"", Pattern.DOTALL);
            Matcher matcher = itemPattern.matcher(content);
            while (matcher.find()) {
                String id = matcher.group(1).trim();
                String title = matcher.group(2).trim();
                categoryMap.put(id, title);
            }
        } catch (IOException e) {
            // Se il JSON non è in cache, si farà fallback sull'ID categoria
        }
    }

    private String[] parseCsvLine(String line) {
        java.util.List<String> tokens = new java.util.ArrayList<>();
        Matcher matcher = CSV_PATTERN.matcher(line);
        while (matcher.find()) {
            String val = matcher.group(1) != null ? matcher.group(1) : matcher.group(2);
            tokens.add(val.trim());
        }
        return tokens.toArray(new String[0]);
    }

    @Override
    public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
        String line = value.toString();

        // Salta la riga di intestazione
        if (key.get() == 0 && line.startsWith("video_id,")) {
            return;
        }

        String[] fields = parseCsvLine(line);
        // category_id è all'indice 4, views all'indice 7
        if (fields.length <= 7) {
            return;
        }

        String categoryId = fields[4].trim();
        String viewsStr = fields[7].trim();

        try {
            long views = Long.parseLong(viewsStr);
            if (views < 0) {
                return;
            }

            String categoryTitle = categoryMap.getOrDefault(categoryId, "CategoryID_" + categoryId);
            String outKey = regionPrefix + " - " + categoryTitle;

            context.write(new Text(outKey), new LongWritable(views));
        } catch (NumberFormatException e) {
            // Ignora righe malformate o con views non numeriche
        }
    }
}
