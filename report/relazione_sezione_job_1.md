# Job 1: Individuazione dei Video con Numero di Dislikes Maggiore dei Likes

## Ambiente di esecuzione - Hardware e Software

**CPU**: Intel Core i5-7200u (2 CORE | 4 THREAD)

**RAM**: 8GB DDR3

**OS**: openSUSE Tumbleweed (Linux 7.3.5-1-default)

**Operatore**: Vito Stefano Birardi

## 1. Descrizione e Pipeline MapReduce

L'obiettivo del **Job 1** è individuare i titoli dei video YouTube (`title`) che, all'interno delle classifiche giornaliere dei video in tendenza, presentano un **numero di dislikes strettamente maggiore rispetto al numero di likes** (dislikes > likes).

Poiché un medesimo video può comparire in tendenza per più giorni consecutivi o in diverse regioni geografiche, la soluzione adottata prevede **un singolo job MapReduce** strutturato per filtrare i record direttamente in fase di *Map*, ridurre il traffico di rete mediante l'uso di `NullWritable` come tipo valore e l'impiego di `Reducer_job1` anche come **Combiner** (`conf.setCombinerClass(Reducer_job1.class)`), garantendo infine in fase di *Reduce* l'emissione deduplicata di ciascun titolo univoco una sola volta. Il filtro regionale supporta sia preset numerici (`3`, `6`, `10`/`ALL`) sia elenchi personalizzati tramite la proprietà `yt.target.region`, con rilevamento automatico della regione dal percorso del file di input (`map.input.file`).

### Pipeline di Elaborazione

```
Input CSV (Regioni YouTube: US, GB, DE, CA, FR, RU, MX, KR, JP, IN)
       │
       ▼
[ Mapper_job1 ]
  • configure(): legge yt.target.region e rileva la regione da map.input.file
  • map(): incrementa RECORDS_READ e scarta righe vuote o header ("video_id,...")
  • Parsing CSV completo tramite parseCsvLine() (gestione doppi apici escaped "" e virgole interne)
  • Verifica integrità (>= 10 colonne) e normalizzazione titolo (normalizeTitle() con >= 1 carattere alfanumerico)
  • Parsing numerico di likes (col. 8) e dislikes (col. 9) e verifica dislikes > likes
  • Aggiornamento contatori regionali (RECORDS_US..RECORDS_IN / RECORDS_UNKNOWN) e filtro allowedRegions
  • Incremento VALID_RECORDS ed emissione <title, NullWritable>
       │
       ▼
[ Combiner (Reducer_job1) & Shuffle & Sort ]
  • Deduplicazione locale sul nodo di Map e ordinamento lessicografico per chiave (title)
       │
       ▼
[ Reducer_job1 ]
  • reduce(): verifica chiave/valori non nulli e titolo non vuoto
  • Incrementa REDUCE_UNIQUE_TITLES_EMITTED ed emette <title, NullWritable>
       │
       ▼
Output HDFS/Locale (Elenco Univoco Titoli Video) + Aggiornamento benchmark_job1.xlsx


```

## 2. Pseudocodice

Di seguito è riportata la logica algoritmica delle fasi di **Map** e **Reduce** (condivisa anche dal **Combiner**):

```
// --- FASE DI MAP ---
CONFIGURE(conf):
    rawFilter <- conf.get("yt.target.region", default = "ALL").trim().toUpperCase()
    allowedRegions <- parseRegionFilter(rawFilter) // ALL/10 -> 10 regioni; 3 -> US,GB,DE; 6 -> US,GB,DE,CA,FR,RU; o lista custom
    inputFile <- conf.get("map.input.file", default = "")
    region <- detectRegionFromPath(inputFile) // fallback: "UNKNOWN"

MAP(key, line):
    incrementCounter(RECORDS_READ)

    if line is empty OR line starts with "video_id," then
        incrementCounter(DISCARDED_RECORDS)
        return

    cols <- parseCsvLine(line)
    if cols.size() < 10 then
        incrementCounter(DISCARDED_RECORDS)
        return

    title <- normalizeTitle(cols[2]) // rimuove virgolette, collassa spazi, richiede >= 1 carattere alfanumerico
    if title is empty then
        incrementCounter(DISCARDED_RECORDS)
        return

    parse likes (cols[8]) and dislikes (cols[9]) as long
    if parsing fails OR dislikes <= likes then
        incrementCounter(DISCARDED_RECORDS)
        return

    incrementRegionCounter(region)

    if region not in allowedRegions then
        incrementCounter(DISCARDED_RECORDS)
        return

    incrementCounter(VALID_RECORDS)
    emit(title, NullWritable)


// --- FASE DI REDUCE (e COMBINER) ---
REDUCE(title, values):
    if title is null OR values is null OR !values.hasNext() then
        return

    cleanTitle <- title.trim()
    if cleanTitle is empty then
        return

    incrementCounter(REDUCE_UNIQUE_TITLES_EMITTED)
    emit(cleanTitle, NullWritable)


```

## 3. Risultati Ottenuti

I contatori estratti al termine dell'esecuzione dei job (`Counters`) mostrano la distribuzione dei record analizzati, il numero di occorrenze che soddisfano la condizione dislikes > likes e il numero di **titoli univoci** emessi nei file di output (`part-00000`). I risultati si confermano perfettamente deterministici e identici in tutte e tre le modalità di esecuzione (Locale, Pseudo-Distributed senza YARN e Pseudo-Distributed con YARN).

### Riepilogo Statistico per Dimensione del Dataset

| Dataset | Regioni Incluse | File | Dim. (MB) | Record Validi Letti | Occorrenze (Dislikes > Likes) | Record Scartati (Likes ≥ Dislikes) | Titoli Univoci Emessi | Incidenza % su Record Validi | 
| ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | 
| **`input_3`** | US, GB, DE | 3 | 170,72 | 120.705 | **1.690** | 119.015 | **623** | 1,40% | 
| **`input_6`** | US, GB, DE, CA, FR, RU | 6 | 353,59 | 243.049 | **4.464** | 238.585 | **2.748** | 1,84% | 
| **`input_10`** | Tutte (10 Regioni) | 10 | 514,16 | 375.942 | **6.886** | 369.055 | **4.145** | 1,83% | 

### Estratto dell'Output Grezzo (`part-00000` - Risultati Parziali)

Come richiesto dalle specifiche del progetto per il Job 1, si riporta un estratto rappresentativo dei titoli univoci restituiti in output (ordinati alfabeticamente dal framework Hadoop):

```
#MeToo Backlash | November 22, 2017 Act 1 | Full Frontal on TBS
$1,000,000,000 Yacht vs $1,000 Yacht!
100% Proof That The Earth Is Flat!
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

* **Selettività del filtro:** I video con più dislikes che likes rappresentano una netta minoranza dei contenuti in tendenza (tra l'1,40% e l'1,84% dei record totali), confermando che i video virali tendono generalmente a ricevere un feedback positivo.

* **Effetto della deduplicazione:** Nel dataset `input_3` (US, GB, DE), le **1.690** occorrenze giornaliere corrispondono a **623** video distinti (una media di circa 2,71 giorni/regioni di permanenza in classifica per video). Estendendo l'analisi a tutte e 10 le regioni (`input_10`), i record validi salgono a **6.886**, producendo **4.145** titoli univoci.

## 4. Analisi delle Performance (Benchmark Job 1)

Sono stati eseguiti **9 benchmark sperimentali** sul codice ottimizzato (con `NullWritable` e `Combiner`), combinando le 3 dimensioni crescenti del dataset (`input_3`, `input_6` e `input_10`, corrispondenti rispettivamente a `3`, `6` e `10` file CSV) con le 3 modalità di esecuzione Hadoop configurate (`Locale`, `Pseudo_NoYARN`, `Pseudo_ConYARN`).

### Tabella Comparativa dei Tempi di Esecuzione (Real) e Throughput

| Dataset | Regioni | Dim. (MB) | Record Letti | Locale Real (s) | Locale Throughput (MB/s) | Pseudo No YARN Real (s) | Pseudo No YARN Throughput (MB/s) | Pseudo Con YARN Real (s) | Pseudo Con YARN Throughput (MB/s) | Overhead YARN vs No YARN (s) | Rapporto YARN / No YARN | 
| ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | 
| **`input_3`** | US, GB, DE | 170,72 | 120.705 | **8,300** | 20,57 | **9,200** | 18,56 | **35,000** | 4,88 | **+25,800** | **3,80x** | 
| **`input_6`** | US, GB, DE, CA, FR, RU | 353,59 | 243.049 | **11,300** | 31,29 | **13,400** | 26,39 | **43,000** | 8,22 | **+29,600** | **3,21x** | 
| **`input_10`** | Tutte (10 Regioni) | 514,16 | 375.942 | **13,200** | 38,95 | **16,500** | 31,16 | **61,000** | 8,43 | **+44,500** | **3,70x** | 
| **MEDIA** | *Media sui 3 dataset* | **346,16** | **246.565** | **10,933** | **30,27** | **13,033** | **25,37** | **46,333** | **7,18** | **+33,300** | **3,57x** | 

### Rappresentazione Grafica dei Tempi di Esecuzione

![Confronto Tempi Real (s) per Ambiente e Dimensione Input — Job 1](img/istogramma_job_1.png)

![Andamento Tempi Real (s) al Crescere del Dataset — Job 1](img/grafico_linee_job_1.png)

### Osservazioni e Commento Critico

1. **Predominio della Modalità Locale e crescita del throughput:** La modalità *Locale* risulta la più veloce su tutti e tre i dataset con tempi di **8,300 s** (`input_3`), **11,300 s** (`input_6`) e **13,200 s** (`input_10`), per una media di **10,933 s**. Al crescere del dataset da 170,72 MB a 514,16 MB (circa 3,01x in volume), il tempo aumenta solo di **1,59x** (da 8,300 s a 13,200 s), facendo salire il throughput da **20,57 MB/s** a **38,95 MB/s** (media **30,27 MB/s**) grazie all'accesso diretto al filesystem locale e all'ammortamento dei costi fissi di avvio della JVM.

2. **Allineamento di `Pseudo_NoYARN` e scalabilità sui blocchi HDFS:** L'esecuzione su HDFS senza YARN registra **9,200 s** (`input_3`), **13,400 s** (`input_6`) e **16,500 s** (`input_10`), con una media di **13,033 s**. Il sovraccarico rispetto alla modalità *Locale* resta contenuto tra **+0,900 s** (`input_3`) e **+3,300 s** (`input_10`), mentre il throughput cresce da **18,56 MB/s** a **31,16 MB/s** (media **25,37 MB/s**), dimostrando che il combinato disposto di `NullWritable` e `Combiner` riduce sensibilmente il peso dell'I/O e della deduplicazione intermedia su HDFS.

3. **Peso di YARN su singola macchina (`Pseudo_ConYARN` vs `Pseudo_NoYARN`):** L'esecuzione con YARN richiede **35,000 s** (`input_3`), **43,000 s** (`input_6`) e **61,000 s** (`input_10`), con una media di **46,333 s** e un throughput medio di **7,18 MB/s** (da 4,88 MB/s a 8,43 MB/s). Rispetto a `Pseudo_NoYARN`, YARN introduce un overhead di **+25,800 s** su `input_3` (rapporto **3,80x**), **+29,600 s** su `input_6` (rapporto **3,21x**) e **+44,500 s** su `input_10` (rapporto **3,70x**), con una media di **+33,300 s** e **3,57x**: su un singolo nodo e su dataset fino a 514,16 MB, la gestione dei container tramite *ResourceManager*, *NodeManager* e *ApplicationMaster* incide molto più del tempo effettivo di elaborazione dei dati.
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
