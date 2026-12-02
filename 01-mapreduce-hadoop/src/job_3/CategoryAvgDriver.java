package CategoryAvg;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import java.net.URI;

public class CategoryAvgDriver {

    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("Usage: CategoryAvgDriver <input path> <output path>");
            System.exit(2);
        }

        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "Category Highest Average Views");

        job.setJarByClass(CategoryAvgDriver.class);
        job.setMapperClass(CategoryAvgMapper.class);
        job.setReducerClass(CategoryAvgReducer.class);

        // Impostato a 1 così il confronto globale del massimo in cleanup() avviene su tutte le chiavi
        job.setNumReduceTasks(1);

        // Tipi intermedi emessi dal Mapper
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(LongWritable.class);

        // Tipi finali emessi dal Reducer
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(DoubleWritable.class);

        Path inputPath = new Path(args[0]);
        Path outputPath = new Path(args[1]);

        FileInputFormat.addInputPath(job, inputPath);
        FileOutputFormat.setOutputPath(job, outputPath);

        // Aggiunge automaticamente eventuali file *_category_id.json presenti nella cartella di input alla cache
        FileSystem fs = inputPath.getFileSystem(conf);
        if (fs.exists(inputPath) && fs.isDirectory(inputPath)) {
            for (FileStatus status : fs.listStatus(inputPath)) {
                String name = status.getPath().getName();
                if (name.endsWith("_category_id.json")) {
                    job.addCacheFile(new URI(status.getPath().toUri().toString() + "#" + name));
                }
            }
        }

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}