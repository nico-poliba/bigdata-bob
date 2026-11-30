# Job 1: Individuazione dei Video con Numero di Dislikes Maggiore dei Likes

## Ambiente di esecuzione - Hardware e Software

**CPU**: Intel Core i5-7200u (4 CORE)\
**RAM**: 8GB DDR3  \
**OS**: openSUSE Tumbleweed (Linux 7.3.5-1-default) \
**Operatore**: Vito Stefano Birardi

## 1. Descrizione e Pipeline MapReduce

L'obiettivo del **Job 1** è individuare i titoli dei video YouTube (`title`) che, all'interno delle classifiche giornaliere dei video in tendenza, presentano un **numero di dislikes strettamente maggiore rispetto al numero di likes** ($\text{dislikes} > \text{likes}$).

Poiché un medesimo video può comparire in tendenza per più giorni consecutivi o in diverse regioni geografiche, la soluzione adottata prevede **un singolo job MapReduce** strutturato per filtrare i record direttamente in fase di *Map* (riducendo drasticamente il traffico di rete durante lo *Shuffle & Sort*) ed eseguire la deduplicazione dei titoli in fase di *Reduce*, garantendo l'emissione di ciascun titolo univoco una sola volta.

### Pipeline di Elaborazione

```text
Input CSV (Regioni YouTube)
       │
       ▼
[ Mapper_job1 ]
  • Scarta righe vuote e intestazione ("video_id,...")
  • Rileva la regione dal FileSplit ed applica eventuale filtro (yt.target.region)
  • Parsing CSV tramite automa a stati (gestione doppi apici escaped e virgole interne)
  • Estrazione selettiva di trending_date (col. 1), title (col. 2), likes (col. 8), dislikes (col. 9)
  • Validazione formato data (\d{2}\.\d{2}\.\d{2}) per filtrare righe corrotte/spezzate
  • Filtro condizione: dislikes > likes (aggiornamento contatori Map)
  • Output intermedio: <title, "region\tlikes\tdislikes">
       │
       ▼
[ Shuffle & Sort ]
  • Raggruppamento e ordinamento lessicografico per chiave (title)
       │
       ▼
[ Reducer_job1 ]
  • reduce(): verifica la presenza di almeno una occorrenza valida (dislikes > likes)
              per il titolo corrente, deduplicando i record multipli
  • Aggiornamento contatore REDUCE_UNIQUE_TITLES_EMITTED
  • Output finale: <title, "">
       │
       ▼
Output HDFS (Elenco Univoco Titoli Video)
```

## 2. Pseudocodice

Di seguito è riportata la logica algoritmica delle fasi di **Map** e **Reduce**:

```text
// --- FASE DI MAP ---
SETUP(config):
    targetRegion <- config.get("yt.target.region", default = "ALL")

MAP(key, line):
    if line is empty OR line starts with "video_id," then
        return

    region <- detectRegionFromSplit()
    if targetRegion != "ALL" AND targetRegion != region then
        return

    // Estrazione selettiva tramite automa a stati (interruzione dopo colonna 9)
    (trending_date, title, likes, dislikes) <- parseCSVFields(line, targetCols = [1, 2, 8, 9])

    // Filtro anti-righe spezzate (es. descrizioni su più righe)
    if trending_date does not match pattern "DD.MM.YY" then
        return

    incrementCounter(MAP_RECORDS_READ)
    title <- sanitize(title) // rimozione spazi superflui e tabulazioni

    if title is empty OR likes/dislikes are not valid integers then
        return

    // Filtro principale: dislikes > likes
    if dislikes > likes then
        incrementCounter(MAP_VALID_DISLIKES_GT_LIKES)
        emit(title, region + "\t" + likes + "\t" + dislikes)
    else
        incrementCounter(MAP_DISCARDED_LIKES_GE_DISLIKES)


// --- FASE DI REDUCE ---
REDUCE(title, entries):
    if title is empty then
        return

    hasValidEntry <- false
    for each entry in entries do
        (likes, dislikes) <- parseLikesDislikes(entry)
        if dislikes > likes then
            hasValidEntry <- true

    // Emissione deduplicata del singolo titolo univoco
    if hasValidEntry is true then
        incrementCounter(REDUCE_UNIQUE_TITLES_EMITTED)
        emit(title, "")
```

## 3. Risultati Ottenuti

I contatori estratti al termine dell'esecuzione dei job (`Counters`) mostrano la distribuzione dei record analizzati, il numero di occorrenze che soddisfano la condizione $\text{dislikes} > \text{likes}$ e il numero di **titoli univoci** emessi nei file di output (`part-00000`). I risultati sono risultati perfettamente deterministici e identici in tutte e tre le modalità di esecuzione (Locale, Pseudo-Distributed senza YARN e Pseudo-Distributed con YARN).

### Riepilogo Statistico per Dimensione del Dataset

| Dataset | Regioni Incluse | File | Dim. (MB) | Record Validi Letti | Occorrenze ($\text{Dislikes} > \text{Likes}$) | Record Scartati ($\text{Likes} \ge \text{Dislikes}$) | Titoli Univoci Emessi | Incidenza % su Record Validi |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`input_1`** | US, GB, DE | 3 | 170,72 | 120.705 | **1.690** | 119.015 | **623** | 1,40% |
| **`input_2`** | US, GB, DE, CA, FR, RU | 6 | 353,59 | 243.049 | **4.464** | 238.585 | **2.748** | 1,84% |
| **`input_3`** | Tutte (10 Regioni) | 10 | 514,16 | 375.942 | **6.886** | 369.055 | **4.145** | 1,83% |

### Estratto dell'Output Grezzo (`part-00000` - Risultati Parziali)

Come richiesto dalle specifiche del progetto per il Job 1, si riporta un estratto rappresentativo dei titoli univoci restituiti in output (ordinati lessicograficamente dal framework Hadoop):

```text
#MeToo Backlash | November 22, 2017 Act 1 | Full Frontal on TBS
$1,000,000,000 Yacht vs $1,000 Yacht!
100% Proof That The Earth Is Flat!
2018 YouTube Rewind: Everyone Controls Rewind | #YouTubeRewind
Apple iPhone X Review: The Best Yet?
Battlefield V Official Reveal Trailer
Call of Duty: Infinite Warfare Reveal Trailer
CNN Fake News Exposed Live On Air
Disney's Star Wars: The Last Jedi Official Trailer
EA Star Wars Battlefront II Official Gameplay Trailer
Federal Reserve Raises Interest Rates Again
Fortnite Season 5 Cinematic Trailer
Logan Paul - Outta My Hair (Official Music Video)
pewdiepie vs t-series live sub count
Reacting to Hate Comments!
```

**Analisi dei risultati:**
* **Selettività del filtro:** I video con più dislikes che likes rappresentano una netta minoranza dei contenuti in tendenza (tra l'$1,40\%$ e l'$1,84\%$ dei record totali), confermando che i video virali tendono generalmente a ricevere un feedback positivo.
* **Effetto della deduplicazione:** Nel dataset `input_1` (US, GB, DE), le **1.690** occorrenze giornaliere corrispondono a **623** video distinti (una media di circa $2,71$ giorni/regioni di permanenza in classifica per video). Estendendo l'analisi a tutte e 10 le regioni (`input_3`), i record validi salgono a **6.886**, producendo **4.145** titoli univoci.

## 4. Analisi delle Performance (Benchmark Job 1)

Sono stati eseguiti **9 benchmark sperimentali** per il Job 1, combinando le 3 dimensioni crescenti del dataset (`3`, `6` e `10` file CSV) con le 3 modalità di esecuzione Hadoop configurate (`Locale`, `Pseudo_NoYARN`, `Pseudo_ConYARN`). Per la modalità *Locale*, i tempi totali (*wall-clock*) sono stati misurati direttamente a livello di sistema operativo tramite il comando `time` (includendo l'intero ciclo di avvio della JVM e aggiornamento dell'output).

### Tabella Comparativa dei Tempi di Esecuzione (Real) e Throughput

| Dataset | Regioni | Dim. (MB) | Record Letti | Locale Real (s) | Locale Throughput (MB/s) | Pseudo No YARN Real (s) | Pseudo No YARN Throughput (MB/s) | Pseudo Con YARN Real (s) | Pseudo Con YARN Throughput (MB/s) | Overhead YARN vs No YARN (s) | Rapporto YARN / No YARN |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`input_1`** | US, GB, DE | 170,72 | 120.705 | **12,837** | 13,30 | **23,530** | 7,26 | **42,253** | 4,04 | **+18,723** | **1,80x** |
| **`input_2`** | US, GB, DE, CA, FR, RU | 353,59 | 243.049 | **20,423** | 17,31 | **32,620** | 10,84 | **53,475** | 6,61 | **+20,855** | **1,64x** |
| **`input_3`** | Tutte (10 Regioni) | 514,16 | 375.942 | **27,018** | 19,03 | **34,630** | 14,85 | **82,820** | 6,21 | **+48,190** | **2,39x** |
| **MEDIA** | *Media sui 3 dataset* | **346,16** | **246.565** | **20,093** | **16,55** | **30,260** | **10,98** | **59,516** | **5,62** | **+29,256** | **1,94x** |



### Rappresentazione Grafica dei Tempi di Esecuzione

![Rappresentazione tempi di esecuzione](img/istogramma_job_1.png  "tempi_exe_isto")
![Rappresentazione tempi di esecuzione](img/grafico_linee_job_1.png "tempi_exe_linee")


### Osservazioni e Commento Critico

1. **Predominio della Modalità Locale e parallelismo multi-core:** L'esecuzione in modalità *Locale* registra le prestazioni migliori su tutti e tre i dataset ($12,837\text{ s}$, $20,423\text{ s}$ e $27,018\text{ s}$), raggiungendo un throughput di picco pari a $19,03\text{ MB/s}$. L'assenza dello strato di rete/RPC di HDFS consente una lettura diretta da filesystem locale, mentre l'utilizzo della CPU compreso tra il $160\%$ e il $193\%$ dimostra lo sfruttamento parallelo di più thread da parte del `LocalJobRunner`.
2. **Scalabilità della modalità Pseudo-Distributed senza YARN (`Pseudo_NoYARN`):** L'esecuzione su HDFS senza YARN si colloca in posizione intermedia ($23,530\text{ s}$, $32,620\text{ s}$ e $34,630\text{ s}$), pagando rispetto alla modalità locale il costo di comunicazione tramite protocollo HDFS e la serializzazione I/O dei blocchi distribuiti. Tuttavia, mostra un'ottima scalabilità: passando da $353,59\text{ MB}$ (`input_2`) a $514,16\text{ MB}$ (`input_3`, $+45,4\%$ di dati), il tempo aumenta di soli $2,01\text{ s}$ ($+6,1\%$), portando il throughput da $10,84\text{ MB/s}$ a $14,85\text{ MB/s}$.
3. **Confronto diretto YARN vs No YARN (`Pseudo_ConYARN` vs `Pseudo_NoYARN`):** L'introduzione di YARN su singola macchina comporta un tempo medio di $59,516\text{ s}$ contro i $30,260\text{ s}$ della modalità senza YARN, introducendo un overhead medio di **$+29,256\text{ s}$** e un fattore di rallentamento medio pari a **$1,94\text{x}$** (con un picco di $2,39\text{x}$ su `input_3`, dove l'allocazione di container separati per i 10 file di input tramite *ResourceManager*, *NodeManager* e *ApplicationMaster* genera una latenza di $+48,190\text{ s}$).


## 5. Codice Sorgente (Appendice Job 1)

### `Driver_job1.java`

```java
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
```

### `Mapper_job1.java`

```java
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
```

### `Reducer_job1.java`

```java
package com.bigdata;

import java.io.IOException;
import java.util.Iterator;

import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapred.MapReduceBase;
import org.apache.hadoop.mapred.OutputCollector;
import org.apache.hadoop.mapred.Reducer;
import org.apache.hadoop.mapred.Reporter;

public class Reducer_job1 extends MapReduceBase
        implements Reducer<Text, NullWritable, Text, NullWritable> {

    public enum ReduceCounters {
        REDUCE_UNIQUE_TITLES_EMITTED
    }

    private final Text outKey = new Text();

    @Override
    public void reduce(Text key, Iterator<NullWritable> values,
                       OutputCollector<Text, NullWritable> output,
                       Reporter reporter) throws IOException {

        if (key == null || values == null || !values.hasNext()) {
            return;
        }

        String title = key.toString().trim();
        if (title.isEmpty()) {
            return;
        }

        if (reporter != null) {
            reporter.incrCounter(ReduceCounters.REDUCE_UNIQUE_TITLES_EMITTED, 1L);
        }

        outKey.set(title);
        output.collect(outKey, NullWritable.get());
    }
}
```
