package com.bigdata;

import java.util.Locale;

import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapred.FileInputFormat;
import org.apache.hadoop.mapred.FileOutputFormat;
import org.apache.hadoop.mapred.JobClient;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapred.TextInputFormat;
import org.apache.hadoop.mapred.TextOutputFormat;

public class Driver_job1 {

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Usage: Driver_job1 <input path> <output path> [label]");
            System.exit(1);
        }

        String inputPath = args[0];
        String outputPath = args[1];
        String runLabel = (args.length >= 3) ? args[2] : "run";

        JobConf conf = new JobConf(Driver_job1.class);
        conf.setJobName("dislikes-gt-likes-" + runLabel);

        conf.setMapperClass(Mapper_job1.class);
        conf.setReducerClass(Reducer_job1.class);

        conf.setOutputKeyClass(Text.class);
        conf.setOutputValueClass(Text.class);

        conf.setInputFormat(TextInputFormat.class);
        conf.setOutputFormat(TextOutputFormat.class);

        FileInputFormat.setInputPaths(conf, new Path(inputPath));
        FileOutputFormat.setOutputPath(conf, new Path(outputPath));

        String framework = conf.get("mapreduce.framework.name", "local");
        String defaultFs = conf.get("fs.defaultFS", "file:///");

        System.out.println("=== BENCHMARK START ===");
        System.out.println("Label     : " + runLabel);
        System.out.println("Framework : " + framework);
        System.out.println("DefaultFS : " + defaultFs);
        System.out.println("Input     : " + inputPath);
        System.out.println("Output    : " + outputPath);

        long startNs = System.nanoTime();
        JobClient.runJob(conf);
        long elapsedNs = System.nanoTime() - startNs;

        double elapsedSec = elapsedNs / 1_000_000_000.0;
        long elapsedMs = elapsedNs / 1_000_000L;

        System.out.println("=== BENCHMARK RESULT ===");
        System.out.printf(Locale.US, "Elapsed   : %.3f s (%d ms)%n", elapsedSec, elapsedMs);
        System.out.println("========================");
    }
}
