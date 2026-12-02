package yt_job_2;

import java.io.IOException;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapred.MapReduceBase;
import org.apache.hadoop.mapred.Mapper;
import org.apache.hadoop.mapred.OutputCollector;
import org.apache.hadoop.mapred.Reporter;

public class YT_job2_Mapper extends MapReduceBase implements Mapper<LongWritable, Text, Text, IntWritable> {

    private final static IntWritable ONE = new IntWritable(1);
    private Text channelKey = new Text();

    @Override
    public void map(LongWritable key, Text value,
                    OutputCollector<Text, IntWritable> output,
                    Reporter reporter) throws IOException {

        String line = value.toString();

        // 1. Saltiamo la riga di intestazione (header) ed eventuali righe vuote
        if (line.isEmpty() || line.startsWith("video_id,")) {
            return;
        }

        // 2. Piccolo automa per estrarre colonna 1 (trending_date) e colonna 3 (channel_title)
        boolean inQuotes = false;
        int colIndex = 0;
        StringBuilder trendingDate = new StringBuilder();
        StringBuilder channel = new StringBuilder();

        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);

            if (c == '"') {
                inQuotes = !inQuotes;
            } else if (c == ',' && !inQuotes) {
                colIndex++;
                if (colIndex > 3) {
                    break; // Abbiamo già data e canale, ignoriamo il resto della riga!
                }
            } else if (colIndex == 1) {
                trendingDate.append(c);
            } else if (colIndex == 3) {
                channel.append(c);
            }
        }

        // 3. Controllo anti-righe spezzate: se la colonna 1 non è nel formato XX.XX.XX, scartiamo la riga
        String dateStr = trendingDate.toString().trim();
        if (!dateStr.matches("\\d{2}\\.\\d{2}\\.\\d{2}")) {
            return;
        }

        // 4. Emettiamo (Canale, 1) solo se abbiamo trovato un nome valido
        String channelName = channel.toString().trim();
        if (!channelName.isEmpty()) {
            channelKey.set(channelName);
            output.collect(channelKey, ONE);
        }
    }
}