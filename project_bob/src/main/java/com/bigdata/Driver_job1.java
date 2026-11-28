package com.bigdata;

import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.util.Locale;

import org.apache.hadoop.fs.ContentSummary;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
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
            System.err.println("Usage: Driver_job1 <input path> <output path> [label] [region: ALL|US|GB|DE]");
            System.exit(1);
        }

        String inputPathStr = args[0];
        String outputPathStr = args[1];
        String runLabel = (args.length >= 3) ? args[2] : "run";
        String targetRegion = (args.length >= 4) ? args[3].trim().toUpperCase(Locale.ROOT) : "ALL";

        JobConf conf = new JobConf(Driver_job1.class);
        conf.setJobName("dislikes-gt-likes-" + runLabel + "-" + targetRegion);
        conf.set("video.target.region", targetRegion);

        conf.setMapperClass(Mapper_job1.class);
        conf.setReducerClass(Reducer_job1.class);

        conf.setMapOutputKeyClass(Text.class);
        conf.setMapOutputValueClass(Text.class);
        conf.setOutputKeyClass(Text.class);
        conf.setOutputValueClass(Text.class);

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

        System.out.println("=== BENCHMARK START ===");
        System.out.println("Label        : " + runLabel);
        System.out.println("Region       : " + targetRegion);
        System.out.println("Environment  : " + envMode);
        System.out.println("Framework    : " + framework);
        System.out.println("DefaultFS    : " + defaultFs);
        System.out.println("Input        : " + inputPathStr + " (" + fileCount + " files, "
                + String.format(Locale.US, "%.2f", inputSizeMb) + " MB)");
        System.out.println("Output       : " + outputPathStr);

        long startNs = System.nanoTime();
        RunningJob runningJob = JobClient.runJob(conf);
        long elapsedNs = System.nanoTime() - startNs;

        double elapsedSec = elapsedNs / 1_000_000_000.0;
        long elapsedMs = elapsedNs / 1_000_000L;

        Counters counters = runningJob.getCounters();
        long recordsRead = getCounterSafe(counters, Mapper_job1.BenchmarkCounters.MAP_RECORDS_READ);
        long validDislikesGtLikes = getCounterSafe(counters, Mapper_job1.BenchmarkCounters.MAP_VALID_DISLIKES_GT_LIKES);
        long discardedLikesGeDislikes = getCounterSafe(counters, Mapper_job1.BenchmarkCounters.MAP_DISCARDED_LIKES_GE_DISLIKES);
        long regionUs = getCounterSafe(counters, Mapper_job1.BenchmarkCounters.MAP_REGION_US);
        long regionGb = getCounterSafe(counters, Mapper_job1.BenchmarkCounters.MAP_REGION_GB);
        long regionDe = getCounterSafe(counters, Mapper_job1.BenchmarkCounters.MAP_REGION_DE);
        long uniqueTitlesOut = getCounterSafe(counters, Reducer_job1.ReduceCounters.REDUCE_UNIQUE_TITLES_EMITTED);

        System.out.println("=== BENCHMARK RESULT ===");
        System.out.printf(Locale.US, "Elapsed Real            : %.3f s (%d ms)%n", elapsedSec, elapsedMs);
        System.out.println("Map Records Read        : " + recordsRead);
        System.out.println("Valid (dislikes > likes): " + validDislikesGtLikes);
        System.out.println("Discarded (likes >= dis): " + discardedLikesGeDislikes);
        System.out.println("Unique Titles Output    : " + uniqueTitlesOut);
        System.out.println("Region Counts (US/GB/DE): " + regionUs + " / " + regionGb + " / " + regionDe);
        System.out.println("========================");

        appendBenchmarkRow(
                runLabel,
                targetRegion,
                envMode,
                fileCount,
                inputSizeMb,
                recordsRead,
                validDislikesGtLikes,
                discardedLikesGeDislikes,
                uniqueTitlesOut,
                regionUs,
                regionGb,
                regionDe,
                elapsedSec
        );

        System.out.println("Excel updated: " + new File(EXCEL_FILE_PATH).getAbsolutePath());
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

    private static long getCounterSafe(Counters counters, Enum<?> counterEnum) {
        if (counters == null) {
            return 0L;
        }
        try {
            return counters.getCounter(counterEnum);
        } catch (Exception e) {
            return 0L;
        }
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
            long countUs,
            long countGb,
            long countDe,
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
        row.createCell(9).setCellValue(countUs);
        row.createCell(10).setCellValue(countGb);
        row.createCell(11).setCellValue(countDe);
        row.createCell(12).setCellValue(round3(elapsedSec));
        row.createCell(13).setCellFormula(
                String.format(Locale.US, "IF(M%d>0, E%d/M%d, 0)", excelRowNumber, excelRowNumber, excelRowNumber)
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
            "Records_US",
            "Records_GB",
            "Records_DE",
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
