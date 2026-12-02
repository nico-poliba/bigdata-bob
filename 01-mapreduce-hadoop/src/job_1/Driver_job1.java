package com.bigdata;

import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.util.Locale;

import org.apache.hadoop.fs.ContentSummary;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapred.Counters;
import org.apache.hadoop.mapred.FileInputFormat;
import org.apache.hadoop.mapred.FileOutputFormat;
import org.apache.hadoop.mapred.JobClient;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapred.RunningJob;
import org.apache.hadoop.mapred.TextInputFormat;
import org.apache.hadoop.mapred.TextOutputFormat;
import org.apache.poi.ss.usermodel.Row;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.ss.usermodel.Workbook;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;

public class Driver_job1 {

    private static final String EXCEL_FILE_PATH = "benchmark_job1.xlsx";
    private static final String SHEET_NAME = "Benchmark_Job1";

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Usage: Driver_job1 <input path> <output path> [label] [region: ALL|3|6|10|US,GB,DE,...]");
            System.exit(1);
        }
        if (args.length > 0 && (args[0].equals("com.bigdata.Driver_job1") || args[0].equals("Driver_job1"))) {
                    args = java.util.Arrays.copyOfRange(args, 1, args.length);
        }

        String inputPathStr = args[0];
        String outputPathStr = args[1];
        String runLabel = (args.length >= 3) ? args[2] : "run";
        String targetRegion = (args.length >= 4) ? args[3].trim().toUpperCase(Locale.ROOT) : "ALL";

        JobConf conf = new JobConf(Driver_job1.class);
        conf.setJobName("dislikes-gt-likes-" + runLabel + "-" + targetRegion);
        conf.set("yt.target.region", targetRegion);

        conf.setMapperClass(Mapper_job1.class);
        conf.setCombinerClass(Reducer_job1.class);
        conf.setReducerClass(Reducer_job1.class);

        conf.setMapOutputKeyClass(Text.class);
        conf.setMapOutputValueClass(NullWritable.class);
        conf.setOutputKeyClass(Text.class);
        conf.setOutputValueClass(NullWritable.class);

        conf.setInputFormat(TextInputFormat.class);
        conf.setOutputFormat(TextOutputFormat.class);

        Path inPath = new Path(inputPathStr);
        Path outPath = new Path(outputPathStr);
        FileInputFormat.setInputPaths(conf, inPath);
        FileOutputFormat.setOutputPath(conf, outPath);

        FileSystem inFs = inPath.getFileSystem(conf);
        double inputSizeMb = 0.0;
        long fileCount = 0;
        if (inFs.exists(inPath)) {
            ContentSummary summary = inFs.getContentSummary(inPath);
            inputSizeMb = summary.getLength() / (1024.0 * 1024.0);
            fileCount = summary.getFileCount();
        }

        String framework = conf.get("mapreduce.framework.name", "local");
        String defaultFs = conf.get("fs.defaultFS", "file:///");
        String envMode = resolveEnvironmentMode(framework, defaultFs);

        long startTime = System.nanoTime();
        RunningJob job = JobClient.runJob(conf);
        long endTime = System.nanoTime();

        if (!job.isSuccessful()) {
            System.err.println("Job failed!");
            System.exit(1);
        }

        double elapsedSec = (endTime - startTime) / 1_000_000_000.0;
        Counters counters = job.getCounters();

        long recordsRead = getCounterByName(counters, "RECORDS_READ");
        long validRecords = getCounterByName(counters, "VALID_RECORDS");
        long discardedRecords = getCounterByName(counters, "DISCARDED_RECORDS");
        long uniqueTitles = getCounterByName(counters, "REDUCE_UNIQUE_TITLES_EMITTED");

        appendBenchmarkRow(
                runLabel,
                targetRegion,
                envMode,
                fileCount,
                inputSizeMb,
                recordsRead,
                validRecords,
                discardedRecords,
                uniqueTitles,
                elapsedSec
        );

        System.out.printf(
                Locale.US,
                "Benchmark salvato in %s | Env=%s | Label=%s | Region=%s | UniqueTitles=%d | Time=%.3fs%n",
                EXCEL_FILE_PATH,
                envMode,
                runLabel,
                targetRegion,
                uniqueTitles,
                elapsedSec
        );
    }

    private static String resolveEnvironmentMode(String framework, String defaultFs) {
        boolean isYarn = "yarn".equalsIgnoreCase(framework);
        boolean isLocalFs = defaultFs == null || defaultFs.trim().isEmpty() || defaultFs.startsWith("file://");
        if (isYarn) {
            return "Pseudo_ConYARN";
        }
        if (!isLocalFs) {
            return "Pseudo_NoYARN";
        }
        return "Locale";
    }

    private static long getCounterByName(Counters counters, String counterName) {
        if (counters == null || counterName == null) {
            return 0L;
        }
        try {
            for (String groupName : counters.getGroupNames()) {
                Counters.Group group = counters.getGroup(groupName);
                for (Counters.Counter counter : group) {
                    if (counterName.equalsIgnoreCase(counter.getName())) {
                        return counter.getValue();
                    }
                }
            }
        } catch (Exception e) {
            return 0L;
        }
        return 0L;
    }

    private static void appendBenchmarkRow(
            String label,
            String region,
            String environment,
            long fileCount,
            double sizeMb,
            long recordsRead,
            long validRecords,
            long discardedRecords,
            long uniqueTitles,
            double elapsedSec) throws Exception {

        File file = new File(EXCEL_FILE_PATH);
        Workbook workbook;
        Sheet sheet;

        if (file.exists()) {
            try (FileInputStream fis = new FileInputStream(file)) {
                workbook = new XSSFWorkbook(fis);
            }
            sheet = workbook.getSheet(SHEET_NAME);
            if (sheet == null) {
                sheet = workbook.createSheet(SHEET_NAME);
                createHeaderRow(sheet);
            }
        } else {
            workbook = new XSSFWorkbook();
            sheet = workbook.createSheet(SHEET_NAME);
            createHeaderRow(sheet);
        }

        int nextRowIdx = sheet.getLastRowNum() + 1;
        if (nextRowIdx == 0) {
            createHeaderRow(sheet);
            nextRowIdx = 1;
        }

        Row row = sheet.createRow(nextRowIdx);
        int excelRowNumber = nextRowIdx + 1;

        row.createCell(0).setCellValue(label);
        row.createCell(1).setCellValue(region);
        row.createCell(2).setCellValue(environment);
        row.createCell(3).setCellValue(fileCount);
        row.createCell(4).setCellValue(round3(sizeMb));
        row.createCell(5).setCellValue(recordsRead);
        row.createCell(6).setCellValue(validRecords);
        row.createCell(7).setCellValue(discardedRecords);
        row.createCell(8).setCellValue(uniqueTitles);
        row.createCell(9).setCellValue(round3(elapsedSec));
        row.createCell(10).setCellFormula(
                String.format(Locale.US, "IF(J%d>0, E%d/J%d, 0)", excelRowNumber, excelRowNumber, excelRowNumber)
        );

        try (FileOutputStream fos = new FileOutputStream(file)) {
            workbook.write(fos);
        }
        workbook.close();
    }

    private static void createHeaderRow(Sheet sheet) {
        String[] headers = {
            "Dataset_Label",
            "Region_Filter",
            "Environment",
            "File_Count",
            "Size_MB",
            "Map_Records_Read",
            "Valid_Dislikes_GT_Likes",
            "Discarded_Likes_GE_Dislikes",
            "Unique_Titles_Output",
            "Elapsed_Real_s",
            "Throughput_MB_s"
        };
        Row header = sheet.createRow(0);
        for (int i = 0; i < headers.length; i++) {
            header.createCell(i).setCellValue(headers[i]);
        }
    }

    private static double round3(double value) {
        return Math.round(value * 1000.0) / 1000.0;
    }
}
