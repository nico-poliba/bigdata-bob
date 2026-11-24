package yt_job_2;
import java.io.IOException;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapred.FileInputFormat;
import org.apache.hadoop.mapred.FileOutputFormat;
import org.apache.hadoop.mapred.JobClient;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapred.TextInputFormat;
import org.apache.hadoop.mapred.TextOutputFormat;

public class YT_job2_Driver {
    public static void main(String[] args) throws IOException {
        JobConf conf = new JobConf(YT_job2_Driver.class);
        // Controllo argomenti: input e output obbligatori, N opzionale (default 5)
        if (args.length < 2) {
            System.err.println("Uso: YT_job2_Driver <input> <output> [topN]");
            System.exit(-1);
        }

        int topN = 5; // Valore di default
        if (args.length >= 3) {
            try {
                topN = Integer.parseInt(args[2]);
                if (topN < 1 || topN > 50) {
                    System.err.println("Errore: il parametro N deve essere compreso tra 1 e 50.");
                    System.exit(-1);
                }
            } catch (NumberFormatException e) {
                System.err.println("Errore: il terzo parametro deve essere un numero intero.");
                System.exit(-1);
            }
        }
        conf.setInt("yt.top.n", topN);
        conf.setJobName("Youtube Top5 Trending Channels");
        conf.setOutputKeyClass(Text.class);
        conf.setOutputValueClass(IntWritable.class);
        conf.setMapperClass(YT_job2_Mapper.class);
        conf.setReducerClass(YT_job2_Reducer.class);
        conf.setInputFormat(TextInputFormat.class);
        conf.setOutputFormat(TextOutputFormat.class);
        conf.setNumReduceTasks(1);
        FileInputFormat.setInputPaths(conf, new Path(args[0]));
        FileOutputFormat.setOutputPath(conf, new Path(args[1]));
        JobClient.runJob(conf);
    }
}