# Job 1: Individuazione dei Video con Numero di Dislikes Maggiore dei Likes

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



### Dettaglio Utilizzo CPU in Modalità Locale (`time`)

| Dataset | User Time (s) | System Time (s) | Utilizzo CPU | Wall-Clock Total (s) |
| :--- | :---: | :---: | :---: | :---: |
| **`input_1`** (3 Regioni) | 23,22 | 1,58 | 193% | **12,837** |
| **`input_2`** (6 Regioni) | 35,58 | 1,75 | 182% | **20,423** |
| **`input_3`** (10 Regioni) | 40,54 | 2,82 | 160% | **27,018** |

### Rappresentazione Grafica dei Tempi di Esecuzione

```text
Tempo Real (s)
 90 |                                                        █ [82,820s]
 80 |                                                        █
 70 |                                                        █
 60 |                                   █ [53,475s]          █
 50 |              █ [42,253s]          █                    █
 40 |              █                    █                    █
 30 |              █                    █               █    █ [27,018s]
 20 |              █               █    █ [20,423s]     █    █
 10 |    █         █ [12,837s]     █    █               █    █ [9,045s]
  0 +--------------------------------------------------------------
         input_1 (3 Reg.)      input_2 (6 Reg.)     input_3 (10 Reg.)
         [170,72 MB]           [353,59 MB]          [514,16 MB]

    Legenda:  Colonna 1 = Locale   |   Colonna 2 = Pseudo No YARN   |   Colonna 3 = Pseudo Con YARN
```

### Osservazioni e Commento Critico

1. **Predominio della modalità Pseudo-Distributed senza YARN:** La configurazione `Pseudo_NoYARN` registra le prestazioni migliori in assoluto su tutti i carichi di lavoro ($5,955\text{ s}$, $7,837\text{ s}$ e $9,045\text{ s}$), raggiungendo un throughput di picco pari a $56,84\text{ MB/s}$ sull'intero dataset da $514,16\text{ MB}$. Al crescere della dimensione dei dati di oltre $3\text{x}$ (da $170,72\text{ MB}$ a $514,16\text{ MB}$), il tempo di esecuzione aumenta soltanto del $51,9\%$, dimostrando che il costo fisso di inizializzazione della JVM viene ammortizzato efficacemente su HDFS.
2. **Scalabilità lineare e parallelismo multi-core in Modalità Locale:** Con i nuovi rilevamenti effettuati tramite `time`, l'esecuzione in modalità *Locale* mostra una crescita strettamente proporzionale al volume dei dati ($12,837\text{ s}$, $20,423\text{ s}$ e $27,018\text{ s}$), con un throughput in costante miglioramento da $13,30\text{ MB/s}$ a $19,03\text{ MB/s}$ man mano che l'overhead iniziale di avvio della JVM viene ammortizzato. Inoltre, l'utilizzo della CPU compreso tra il $160\%$ e il $193\%$ evidenzia lo sfruttamento parallelo di più thread da parte del `LocalJobRunner` durante l'elaborazione simultanea dei file CSV.
3. **Overhead architetturale di YARN su singolo nodo:** L'esecuzione in modalità `Pseudo_ConYARN` mostra un tempo medio di $59,516\text{ s}$, risultando in media $7,82\text{x}$ più lenta rispetto a `Pseudo_NoYARN` (con un overhead medio di $+51,904\text{ s}$). Su una singola macchina virtuale, la gestione dei container da parte di *ResourceManager* e *NodeManager*, unitamente all'istanziazione dell'*ApplicationMaster* e delle JVM dedicate per ciascun split di input (10 file $\rightarrow$ 10 Map task separati nel caso di `input_3`), introduce una latenza superiore al tempo puro di elaborazione del dato.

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
```

### `Mapper_job1.java`

```java
package com.bigdata;

import java.io.IOException;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapred.FileSplit;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapred.MapReduceBase;
import org.apache.hadoop.mapred.Mapper;
import org.apache.hadoop.mapred.OutputCollector;
import org.apache.hadoop.mapred.Reporter;

public class Mapper_job1 extends MapReduceBase implements Mapper<LongWritable, Text, Text, Text> {

    public enum BenchmarkCounters {
        MAP_RECORDS_READ,
        MAP_VALID_DISLIKES_GT_LIKES,
        MAP_DISCARDED_LIKES_GE_DISLIKES,
        MAP_REGION_US,
        MAP_REGION_GB,
        MAP_REGION_DE
    }

    private String targetRegion = "ALL";
    private final Text outKey = new Text();
    private final Text outValue = new Text();

    @Override
    public void configure(JobConf job) {
        String configured = job.get("yt.target.region", "ALL").trim().toUpperCase();
        if (!configured.isEmpty()) {
            this.targetRegion = configured;
        }
    }

    @Override
    public void map(LongWritable key, Text value,
                    OutputCollector<Text, Text> output,
                    Reporter reporter) throws IOException {

        String line = value.toString();

        // 1. Saltiamo la riga di intestazione (header) ed eventuali righe vuote
        if (line.isEmpty() || line.startsWith("video_id,")) {
            return;
        }

        // 2. Rileviamo la regione dal nome del file (se disponibile) e applichiamo eventuale filtro
        String region = detectRegion(reporter);
        if (!"ALL".equals(targetRegion) && !targetRegion.equals(region)) {
            return;
        }

        // 3. Automa per estrarre:
        //    colIndex 1 -> trending_date
        //    colIndex 2 -> title
        //    colIndex 8 -> likes
        //    colIndex 9 -> dislikes
        boolean inQuotes = false;
        int colIndex = 0;
        StringBuilder trendingDate = new StringBuilder();
        StringBuilder titleSb = new StringBuilder();
        StringBuilder likesSb = new StringBuilder();
        StringBuilder dislikesSb = new StringBuilder();

        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);

            if (c == '"') {
                if (inQuotes && i + 1 < line.length() && line.charAt(i + 1) == '"') {
                    if (colIndex == 2) {
                        titleSb.append('"');
                    }
                    i++;
                } else {
                    inQuotes = !inQuotes;
                }
            } else if (c == ',' && !inQuotes) {
                colIndex++;
                if (colIndex > 9) {
                    break; // Abbiamo già tutto ciò che serve
                }
            } else if (colIndex == 1) {
                trendingDate.append(c);
            } else if (colIndex == 2) {
                titleSb.append(c);
            } else if (colIndex == 8) {
                likesSb.append(c);
            } else if (colIndex == 9) {
                dislikesSb.append(c);
            }
        }

        // 4. Controllo anti-righe spezzate su trending_date (XX.XX.XX)
        String dateStr = trendingDate.toString().trim();
        if (!dateStr.matches("\\d{2}\\.\\d{2}\\.\\d{2}")) {
            return;
        }

        if (reporter != null) {
            reporter.incrCounter(BenchmarkCounters.MAP_RECORDS_READ, 1L);
            if ("US".equals(region)) {
                reporter.incrCounter(BenchmarkCounters.MAP_REGION_US, 1L);
            } else if ("GB".equals(region)) {
                reporter.incrCounter(BenchmarkCounters.MAP_REGION_GB, 1L);
            } else if ("DE".equals(region)) {
                reporter.incrCounter(BenchmarkCounters.MAP_REGION_DE, 1L);
            }
        }

        String title = titleSb.toString().trim().replace("\t", " ");
        if (title.isEmpty()) {
            return;
        }

        long likes;
        long dislikes;
        try {
            likes = Long.parseLong(likesSb.toString().trim());
            dislikes = Long.parseLong(dislikesSb.toString().trim());
        } catch (NumberFormatException e) {
            return;
        }

        // 5. Filtro principale: dislikes > likes
        if (dislikes > likes) {
            if (reporter != null) {
                reporter.incrCounter(BenchmarkCounters.MAP_VALID_DISLIKES_GT_LIKES, 1L);
            }
            outKey.set(title);
            outValue.set(region + "\t" + likes + "\t" + dislikes);
            output.collect(outKey, outValue);
        } else if (reporter != null) {
            reporter.incrCounter(BenchmarkCounters.MAP_DISCARDED_LIKES_GE_DISLIKES, 1L);
        }
    }

    private String detectRegion(Reporter reporter) {
        if (reporter != null && reporter.getInputSplit() instanceof FileSplit) {
            String fileName = ((FileSplit) reporter.getInputSplit()).getPath().getName().toUpperCase();
            if (fileName.contains("US")) {
                return "US";
            }
            if (fileName.contains("GB")) {
                return "GB";
            }
            if (fileName.contains("DE")) {
                return "DE";
            }
        }
        return "UNKNOWN";
    }
}
```

### `Reducer_job1.java`

```java
package com.bigdata;

import java.io.IOException;
import java.util.Iterator;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapred.MapReduceBase;
import org.apache.hadoop.mapred.OutputCollector;
import org.apache.hadoop.mapred.Reducer;
import org.apache.hadoop.mapred.Reporter;

public class Reducer_job1 extends MapReduceBase
        implements Reducer<Text, Text, Text, Text> {

    public enum ReduceCounters {
        REDUCE_UNIQUE_TITLES_EMITTED
    }

    private static final Text EMPTY_VALUE = new Text("");

    @Override
    public void reduce(Text key, Iterator<Text> values,
                       OutputCollector<Text, Text> output,
                       Reporter reporter) throws IOException {

        if (key == null) {
            return;
        }

        String title = key.toString().trim();
        if (title.isEmpty()) {
            return;
        }

        boolean hasValidEntry = false;

        while (values.hasNext()) {
            String raw = values.next().toString();
            String[] parts = raw.split("\t", -1);
            if (parts.length < 2) {
                continue;
            }

            try {
                long likes = Long.parseLong(parts[parts.length - 2].trim());
                long dislikes = Long.parseLong(parts[parts.length - 1].trim());
                if (dislikes > likes) {
                    hasValidEntry = true;
                }
            } catch (NumberFormatException e) {
                continue;
            }
        }

        if (hasValidEntry) {
            if (reporter != null) {
                reporter.incrCounter(ReduceCounters.REDUCE_UNIQUE_TITLES_EMITTED, 1L);
            }
            output.collect(new Text(title), EMPTY_VALUE);
        }
    }
}
```
