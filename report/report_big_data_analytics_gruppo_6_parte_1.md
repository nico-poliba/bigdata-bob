# Relazione Progetto Big Data Analytics — Parte 1 *Trending YouTube Video Statistics*

**Gruppo 6**  
**Componenti:** Vito Stefano Birardi, Nicolas Bellomo, Giuseppe Oliva  
**Repository GitHub:** https://github.com/nico-poliba/bigdata-bob

# Sommario

- [Informazioni preliminari](#informazioni-preliminari)
- [Formato del Dataset assegnato](#formato-del-dataset-assegnato)
- [Processamento dei Dataset](#processamento-dei-dataset)
- [Job 1: Individuazione dei Video con Numero di Dislikes Maggiore dei Likes](#job-1-individuazione-dei-video-con-numero-di-dislikes-maggiore-dei-likes)
  - [Ambiente di esecuzione - Hardware e Software](#ambiente-di-esecuzione---hardware-e-software)
  - [1. Descrizione e Pipeline MapReduce](#1-descrizione-e-pipeline-mapreduce)
  - [2. Pseudocodice](#2-pseudocodice)
  - [3. Risultati Ottenuti](#3-risultati-ottenuti)
  - [4. Analisi delle Performance (Benchmark Job 1)](#4-analisi-delle-performance-benchmark-job-1)
  - [5. Codice Sorgente (Appendice Job 1)](#5-codice-sorgente-appendice-job-1)
- [Job 2: Top 5 Canali con il Maggior Numero di Video in Tendenza](#job-2-top-5-canali-con-il-maggior-numero-di-video-in-tendenza)
  - [Ambiente di esecuzione - Hardware e Software](#ambiente-di-esecuzione---hardware-e-software-1)
  - [1. Descrizione e Pipeline MapReduce](#1-descrizione-e-pipeline-mapreduce-1)
  - [2. Pseudocodice](#2-pseudocodice-1)
  - [3. Risultati Ottenuti](#3-risultati-ottenuti-1)
  - [4. Analisi delle Performance (Benchmark Job 2)](#4-analisi-delle-performance-benchmark-job-2)
  - [5. Codice Sorgente (Appendice Job 2)](#5-codice-sorgente-appendice-job-2)
- [Job 3: Categoria con il Maggior Numero Medio di Visualizzazioni](#job-3-categoria-con-il-maggior-numero-medio-di-visualizzazioni)
  - [Ambiente di esecuzione - Hardware e Software](#ambiente-di-esecuzione---hardware-e-software-2)
  - [1. Descrizione e Pipeline MapReduce](#1-descrizione-e-pipeline-mapreduce-2)
  - [2. Pseudocodice](#2-pseudocodice-2)
  - [3. Risultati Ottenuti](#3-risultati-ottenuti-2)
  - [4. Analisi delle Performance (Benchmark Job 3)](#4-analisi-delle-performance-benchmark-job-3)
  - [5. Codice Sorgente (Appendice Job 3)](#5-codice-sorgente-appendice-job-3)

---

## Informazioni preliminari

In questo progetto viene analizzato il dataset **Trending YouTube Video Statistics**, una raccolta giornaliera dei video di tendenza (*top trending videos*) pubblicati su YouTube nell'arco di diversi mesi. I dati coprono dieci regioni geografiche — **US, GB, DE, CA, FR** (Stati Uniti, Gran Bretagna, Germania, Canada, Francia) e **RU, MX, KR, JP, IN** (Russia, Messico, Corea del Sud, Giappone, India) — con fino a 200 video in tendenza registrati ogni giorno per ciascuna regione.

I job MapReduce progettati e implementati mediante il framework Hadoop sono tre:

1. **Job 1:** restituire i titoli dei video (`title`) per i quali il numero di *dislike* è maggiore del numero di *like*;
2. **Job 2:** restituire i cinque canali (`channel_title`) con il maggior numero di presenze nelle classifiche dei video in tendenza;
3. **Job 3:** restituire il titolo della categoria (`category title`) con il numero medio più alto di visualizzazioni (`views`).

**Repository GitHub (Codice Sorgente e Report): https://github.com/nico-poliba/bigdata-bob**

---

## Formato del Dataset assegnato

Ogni regione è rappresentata da un file in formato **CSV** (`<REGIONE>videos.csv`) contenente i metadati e le metriche di interazione dei video, affiancato da un file **JSON** (`<REGIONE>_category_id.json`) necessario per associare ciascun identificativo numerico di categoria (`category_id`) al corrispondente titolo testuale, poiché tale mappatura può variare da regione a regione.

Di seguito è riportato un esempio del formato dei record con i principali campi di interesse utilizzati dai job del progetto:

| `video_id` | `trending_date` | `title` | `channel_title` | `category_id` | `views` | `likes` | `dislikes` |
| :--- | :---: | :--- | :--- | :---: | :---: | :---: | :---: |
| `2kyS6SvSYSE` | `17.14.11` | `WE WANT TO TALK ABOUT OUR MARRIAGE` | `CaseyNeistat` | `22` | `748374` | `57527` | `2966` |

*Tabella 1: Esempio di record del dataset Trending YouTube Video Statistics (colonne principali).*

Oltre ai campi mostrati in tabella, ogni record include ulteriori attributi quali `publish_time`, `tags`, `comment_count`, `thumbnail_link`, flag di controllo (`comments_disabled`, `ratings_disabled`, `video_error_or_removed`) e `description`.

---

## Processamento dei Dataset

I dati di ingresso sono organizzati in file separati per singola regione (10 file CSV e 10 file JSON). Per valutare la scalabilità delle implementazioni MapReduce e confrontare i tempi di esecuzione nei diversi ambienti Hadoop (*Local*, *Pseudo-Distributed senza YARN* e *Pseudo-Distributed con YARN*), il dataset è stato suddiviso in tre sottoinsiemi di dimensione crescente:

* **Dataset 1 (`input_1`, 3 Regioni):** record relativi a `US, GB, DE`;
* **Dataset 2 (`input_2`, 6 Regioni):** record relativi a `US, GB, DE, CA, FR, RU`;
* **Dataset 3 (`input_3`, 10 Regioni):** l'intero dataset completo (`US, GB, DE, CA, FR, RU, MX, KR, JP, IN`).

Durante la fase di lettura nei Mapper non è stato necessario modificare fisicamente i file sorgente, ma sono state introdotte operazioni di pulizia e validazione direttamente in fase di *parsing*: in particolare, la rimozione delle righe di intestazione (`video_id,...`), la gestione corretta dei campi racchiusi tra virgolette contenenti virgole interne e lo scarto di eventuali righe corrotte o spezzate su più linee (dovute a caratteri di nuova riga presenti nelle descrizioni dei video).

# Job 1: Individuazione dei Video con Numero di Dislikes Maggiore dei Likes

## Ambiente di esecuzione - Hardware e Software

**CPU**: Intel Core i5-7200U (2 Core | 4 Thread)

**RAM**: 8 GB DDR3

**OS**: openSUSE Tumbleweed (Linux 7.3.5-1-default)

**Operatore**: Vito Stefano Birardi

## 1. Descrizione e Pipeline MapReduce

L'obiettivo del **Job 1** è individuare i titoli dei video YouTube (`title`) che, all'interno delle classifiche giornaliere dei video in tendenza, presentano un **numero di dislikes strettamente maggiore rispetto al numero di likes** (`dislikes > likes`).

Poiché un medesimo video può comparire in tendenza per più giorni consecutivi o in diverse regioni geografiche, la soluzione adottata prevede **un singolo job MapReduce** strutturato per filtrare i record direttamente in fase di *Map*, ridurre il traffico di rete mediante l'uso di `NullWritable` come tipo valore e l'impiego di `Reducer_job1` anche come **Combiner** (`conf.setCombinerClass(Reducer_job1.class)`), garantendo infine in fase di *Reduce* l'emissione deduplicata di ciascun titolo univoco una sola volta. Il filtro regionale supporta sia preset numerici (`1`, `2`, `3`/`ALL`) sia elenchi personalizzati tramite la proprietà `yt.target.region`, con rilevamento automatico della regione dal percorso del file di input (`map.input.file`).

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
    allowedRegions <- parseRegionFilter(rawFilter) // ALL/3 -> 10 regioni; 1 -> US,GB,DE; 2 -> US,GB,DE,CA,FR,RU; o lista custom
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

I contatori estratti al termine dell'esecuzione dei job (`Counters`) mostrano la distribuzione dei record analizzati, il numero di occorrenze che soddisfano la condizione `dislikes > likes` e il numero di **titoli univoci** emessi nei file di output (`part-00000`). I risultati si confermano perfettamente deterministici e identici in tutte e tre le modalità di esecuzione (Locale, Pseudo-Distributed senza YARN e Pseudo-Distributed con YARN).

### Riepilogo Statistico per Dimensione del Dataset

| Dataset | Regioni Incluse | File | Dim. (MB) | Record Validi Letti | Occorrenze (Dislikes > Likes) | Record Scartati (Likes ≥ Dislikes) | Titoli Univoci Emessi | Incidenza % su Record Validi | 
| ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | 
| **`input_1`** | US, GB, DE | 3 | 170,72 | 120.705 | **1.690** | 119.015 | **623** | 1,40% | 
| **`input_2`** | US, GB, DE, CA, FR, RU | 6 | 353,59 | 243.049 | **4.464** | 238.585 | **2.748** | 1,84% | 
| **`input_3`** | Tutte (10 Regioni) | 10 | 514,16 | 375.942 | **6.886** | 369.055 | **4.145** | 1,83% | 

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

* **Effetto della deduplicazione:** Nel dataset `input_1` (US, GB, DE), le **1.690** occorrenze giornaliere corrispondono a **623** video distinti (una media di circa 2,71 giorni/regioni di permanenza in classifica per video). Estendendo l'analisi a tutte e 10 le regioni (`input_3`), i record validi salgono a **6.886**, producendo **4.145** titoli univoci.

## 4. Analisi delle Performance (Benchmark Job 1)

Sono stati eseguiti **9 benchmark sperimentali** sul codice ottimizzato (con `NullWritable` e `Combiner`), combinando le 3 dimensioni crescenti del dataset (`input_1`, `input_2` e `input_3`, corrispondenti rispettivamente a `3`, `6` e `10` file CSV) con le 3 modalità di esecuzione Hadoop configurate (`Locale`, `Pseudo_NoYARN`, `Pseudo_ConYARN`).

### Tabella Comparativa dei Tempi di Esecuzione (Real) e Throughput

| Dataset | Regioni | Dim. (MB) | Record Letti | Locale Real (s) | Locale Throughput (MB/s) | Pseudo No YARN Real (s) | Pseudo No YARN Throughput (MB/s) | Pseudo Con YARN Real (s) | Pseudo Con YARN Throughput (MB/s) | Overhead YARN vs No YARN (s) | Rapporto YARN / No YARN | 
| ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | ----- | 
| **`input_1`** | US, GB, DE | 170,72 | 120.705 | **8,300** | 20,57 | **9,200** | 18,56 | **35,000** | 4,88 | **+25,800** | **3,80x** | 
| **`input_2`** | US, GB, DE, CA, FR, RU | 353,59 | 243.049 | **11,300** | 31,29 | **13,400** | 26,39 | **43,000** | 8,22 | **+29,600** | **3,21x** | 
| **`input_3`** | Tutte (10 Regioni) | 514,16 | 375.942 | **13,300** | 38,66 | **12,500** | 41,13 | **61,000** | 8,43 | **+48,500** | **4,88x** | 
| **MEDIA** | *Media sui 3 dataset* | **346,16** | **246.565** | **10,967** | **30,17** | **11,700** | **28,69** | **46,333** | **7,18** | **+34,633** | **3,96x** | 

### Rappresentazione Grafica dei Tempi di Esecuzione

![Confronto Tempi Real (s) per Ambiente e Dimensione Input — Job 1](img/istogramma_job_1.png)

![Andamento Tempi Real (s) al Crescere del Dataset — Job 1](img/grafico_linee_job_1.png)

### Osservazioni e Commento Critico

1. **Predominio della Modalità Locale e crescita del throughput:** La modalità *Locale* registra tempi molto contenuti su tutti e tre i dataset — **8,300 s** (`input_1`), **11,300 s** (`input_2`) e **13,300 s** (`input_3`) — per una media di **10,967 s**. Al crescere del dataset da 170,72 MB a 514,16 MB (circa 3,01x in volume), il tempo aumenta solo di **1,60x** (da 8,300 s a 13,300 s), facendo salire il throughput da **20,57 MB/s** a **38,66 MB/s** (media **30,17 MB/s**) grazie all'accesso diretto al filesystem locale e all'ammortamento dei costi fissi di avvio della JVM.

2. **Allineamento di `Pseudo_NoYARN` e scalabilità sui blocchi HDFS:** L'esecuzione su HDFS senza YARN registra **9,200 s** (`input_1`), **13,400 s** (`input_2`) e **12,500 s** (`input_3`), con una media di **11,700 s**. Il combinato disposto di `NullWritable` e `Combiner` riduce sensibilmente il peso dell'I/O e della deduplicazione intermedia su HDFS, portando il throughput da **18,56 MB/s** fino a **41,13 MB/s** su `input_3` (media **28,69 MB/s**). Su `input_3`, `Pseudo_NoYARN` (12,500 s) risulta leggermente più rapido rispetto alla modalità *Locale* (13,300 s), una lieve inversione riconducibile alla *page cache* del sistema operativo e alle normali oscillazioni di I/O tra singole run.

3. **Peso di YARN su singola macchina (`Pseudo_ConYARN` vs `Pseudo_NoYARN`):** L'esecuzione con YARN richiede **35,000 s** (`input_1`), **43,000 s** (`input_2`) e **61,000 s** (`input_3`), con una media di **46,333 s** e un throughput medio di **7,18 MB/s** (da 4,88 MB/s a 8,43 MB/s). Rispetto a `Pseudo_NoYARN`, YARN introduce un overhead di **+25,800 s** su `input_1` (rapporto **3,80x**), **+29,600 s** su `input_2` (rapporto **3,21x**) e **+48,500 s** su `input_3` (rapporto **4,88x**), con una media di **+34,633 s** e **3,96x**: su un singolo nodo e su dataset fino a 514,16 MB, la gestione dei container tramite *ResourceManager*, *NodeManager* e *ApplicationMaster* incide molto più del tempo effettivo di elaborazione dei dati.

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
            System.err.println("Usage: Driver_job1 <input path> <output path> [label] [region: ALL|1|2|3|US,GB,DE,...]");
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
        if (filter.isEmpty() || "ALL".equals(filter) || "3".equals(filter)) {
            return ALL_REGIONS;
        }
        if ("1".equals(filter)) {
            return new HashSet<>(Arrays.asList("US", "GB", "DE"));
        }
        if ("2".equals(filter)) {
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

# Job 2: Top 5 Canali con il Maggior Numero di Video in Tendenza

## Ambiente di esecuzione - Hardware e Software

**CPU**: Intel Core i5-4300U (2 Core | 4 Thread) \
**RAM**: 8 GB DDR3 \
**OS**: Ubuntu 26.04.1 LTS \
**Operatore**: Nicolas Bellomo

## 1. Descrizione e Pipeline MapReduce

L'obiettivo del **Job 2** è individuare i **5 canali YouTube** (`channel_title`) che compaiono più frequentemente nelle classifiche giornaliere dei video di tendenza.

A differenza di un approccio basato su due job concatenati, l'implementazione adottata utilizza **un singolo job MapReduce** con un solo task di riduzione (`numReduceTasks = 1`). Questa scelta elimina l'overhead di scrittura e rilettura su HDFS di file intermedi, sfruttando una struttura dati ordinata in memoria (`TreeSet`) all'interno del Reducer per mantenere dinamicamente i primi $N$ elementi (con $N = 5$ configurabile da riga di comando tramite il parametro `yt.top.n`).

### Pipeline di Elaborazione

```text
Input CSV (Regioni YouTube)
       │
       ▼
[ YT_job2_Mapper ]
  • Scarta righe vuote e intestazione ("video_id,...")
  • Parsing CSV tramite automa a stati (gestione virgolette e virgole interne)
  • Estrazione di trending_date (col. 1) e channel_title (col. 3)
  • Validazione formato data (\d{2}\.\d{2}\.\d{2}) per filtrare righe corrotte/spezzate
  • Output intermedio: <channel_title, 1>
       │
       ▼
[ Shuffle & Sort ]
  • Raggruppamento delle occorrenze per chiave (channel_title)
       │
       ▼
[ YT_job2_Reducer (1 Reduce Task) ]
  • reduce(): somma delle occorrenze per ogni canale e inserimento in un TreeSet
              ordinato in modo decrescente, mantenendo al massimo i Top N elementi
  • close(): emissione finale delle N coppie <channel_title, total_count>
       │
       ▼
Output HDFS (Top 5 Canali)
```

## 2. Pseudocodice

Di seguito è riportata la logica algoritmica delle fasi di **Map** e **Reduce** (comprensiva della fase di chiusura `close` del Reducer):

```text
// --- FASE DI MAP ---
MAP(key, line):
    if line is empty OR line starts with "video_id," then
        return

    // Estrazione selettiva delle colonne 1 (trending_date) e 3 (channel_title)
    // gestendo i campi racchiusi tra doppi apici
    (trending_date, channel_title) <- parseCSVFields(line, targetCols = [1, 3])

    // Filtro anti-righe spezzate (es. descrizioni su più righe)
    if trending_date does not match pattern "DD.MM.YY" then
        return

    if channel_title is not empty then
        emit(channel_title, 1)


// --- FASE DI REDUCE (eseguita su un singolo Reducer task) ---
SETUP(config):
    N <- config.getInt("yt.top.n", default = 5)
    topN <- empty TreeSet ordered by (count DESC, channel_title ASC)

REDUCE(channel_title, counts):
    sum <- 0
    for each c in counts do
        sum <- sum + c

    topN.add((channel_title, sum))
    if size(topN) > N then
        topN.removeLast() // Rimuove l'elemento con conteggio minore

CLOSE():
    for each (channel_title, count) in topN do
        emit(channel_title, count)
```

## 3. Risultati Ottenuti

I risultati estratti dai file di output (`part-00000`) mostrano i primi 5 canali per numero di presenze nelle classifiche giornaliere di tendenza al variare delle regioni incluse nel dataset. I risultati sono risultati identici in tutte e tre le modalità di esecuzione (Locale, Pseudo-Distributed senza YARN e Pseudo-Distributed con YARN).

### Dataset 1 (`input_1`): US, GB, DE — 170,72 MB (120.705 record validi)

| Posizione | Canale (`channel_title`) | Video in Tendenza |
| :---: | :--- | :---: |
| **1** | The Late Show with Stephen Colbert | **502** |
| **2** | The Tonight Show Starring Jimmy Fallon | **484** |
| **3** | Late Night with Seth Meyers | **475** |
| **4** | TheEllenShow | **473** |
| **5** | Jimmy Kimmel Live | **465** |

Output grezzo (`part-00000`):
```text
The Late Show with Stephen Colbert	502
The Tonight Show Starring Jimmy Fallon	484
Late Night with Seth Meyers	475
TheEllenShow	473
Jimmy Kimmel Live	465
```

### Dataset 2 (`input_2`): US, GB, DE, CA, FR, RU — 353,59 MB (243.049 record validi)

| Posizione | Canale (`channel_title`) | Video in Tendenza |
| :---: | :--- | :---: |
| **1** | The Late Show with Stephen Colbert | **779** |
| **2** | Late Night with Seth Meyers | **692** |
| **3** | TheEllenShow | **660** |
| **4** | The Tonight Show Starring Jimmy Fallon | **653** |
| **5** | Jimmy Kimmel Live | **636** |

Output grezzo (`part-00000`):
```text
The Late Show with Stephen Colbert	779
Late Night with Seth Meyers	692
TheEllenShow	660
The Tonight Show Starring Jimmy Fallon	653
Jimmy Kimmel Live	636
```

### Dataset 3 (`input_3`): Tutte le 10 Regioni (US, GB, DE, CA, FR, RU, MX, KR, JP, IN) — 514,16 MB (375.942 record validi)

| Posizione | Canale (`channel_title`) | Video in Tendenza |
| :---: | :--- | :---: |
| **1** | The Late Show with Stephen Colbert | **984** |
| **2** | WWE | **804** |
| **3** | Late Night with Seth Meyers | **773** |
| **4** | VikatanTV | **763** |
| **5** | TheEllenShow | **743** |

Output grezzo (`part-00000`):
```text
The Late Show with Stephen Colbert	984
WWE	804
Late Night with Seth Meyers	773
VikatanTV	763
TheEllenShow	743
```

**Analisi dei risultati:** Nei primi due dataset (`input_1` e `input_2`), la Top 5 è interamente dominata dai principali talk show televisivi statunitensi, che godono di un'elevata popolarità trasversale nei mercati anglofoni ed europei (US, GB, CA, DE, FR). Estendendo l'analisi a tutte e 10 le regioni (`input_3`), emergono invece canali con forte impatto globale o su mercati asiatici molto popolosi: **WWE** (804 occorrenze, secondo posto) e l'emittente indiana **VikatanTV** (763 occorrenze, quarto posto), mentre *The Late Show with Stephen Colbert* mantiene saldamente il primato con **984** video in tendenza.

## 4. Analisi delle Performance (Benchmark Job 2)

Sono stati eseguiti **9 benchmark sperimentali** per il Job 2, combinando 3 dimensioni crescenti del dataset di input (`input_1`, `input_2`, `input_3`) con le 3 modalità di esecuzione Hadoop configurate (`Local Mode`, `Pseudo-Distributed senza YARN`, `Pseudo-Distributed con YARN`).

### Tabella Comparativa dei Tempi di Esecuzione (Real)

| Dataset | Regioni | Dim. (MB) | Locale Real (s) | Locale Throughput (MB/s) | Pseudo No YARN Real (s) | Pseudo No YARN Throughput (MB/s) | Pseudo Con YARN Real (s) | Pseudo Con YARN Throughput (MB/s) | Overhead YARN vs No YARN (s) | Rapporto YARN / No YARN |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`input_1`** | US, GB, DE | 170,72 | **13,136** | **13,00** | **11,118** | **15,36** | **43,918** | **3,89** | +32,800 | 3,95x |
| **`input_2`** | US, GB, DE, CA, FR, RU | 353,59 | **20,080** | **17,61** | **14,318** | **24,70** | **54,616** | **6,47** | +40,298 | 3,81x |
| **`input_3`** | Tutte (10 Regioni) | 514,16 | **18,772** | **27,39** | **14,706** | **34,96** | **74,674** | **6,89** | +59,968 | 5,08x |

### Rappresentazione Grafica dei Tempi di Esecuzione

![Confronto Tempi Real (s) per Ambiente e Dimensione Input — Job 2](img/istogramma_job_2.png)

![Andamento Tempi Real (s) al Crescere del Dataset — Job 2](img/grafico_linee_job_2.png)

### Osservazioni e Commento Critico
1. **Impatto dell'overhead di YARN su singola macchina:** L'esecuzione in modalità *Pseudo-Distributed con YARN* risulta sistematicamente la più lenta (media di $57,736\text{ s}$ contro $13,381\text{ s}$ senza YARN, con un rapporto medio di $4,31\text{x}$ e un overhead medio di $+44,355\text{ s}$). Ciò è dovuto al costo fisso di negoziazione delle risorse con il *ResourceManager*, allocazione dei container tramite *NodeManager* e avvio dell'*ApplicationMaster* su una singola macchina.
2. **Efficienza della modalità Pseudo-Distributed senza YARN:** La configurazione *Pseudo No YARN* (esecuzione diretta tramite *LocalJobRunner* su HDFS) ottiene i tempi migliori su tutti i dataset ($11,118\text{ s}$, $14,318\text{ s}$ e $14,706\text{ s}$), scalando in modo quasi costante all'aumentare dei record da $120\text{k}$ a $375\text{k}$.
3. **Andamento in modalità Locale tra 6 e 10 regioni (`input_2` vs `input_3`):** In modalità *Locale*, l'elaborazione completa su tutte e 10 le regioni (`input_3`, $514,16\text{ MB}$) richiede $18,772\text{ s}$, risultando leggermente più rapida rispetto al dataset a 6 regioni (`input_2`, $353,59\text{ MB}$), che ha impiegato $20,080\text{ s}$ ($-1,308\text{ s}$). Poiché entrambi i tempi restano nello stesso ordine di grandezza ($\approx 19\text{--}20\text{ s}$), questa lieve inversione è attribuibile al riutilizzo della *page cache* del sistema operativo, alle ottimizzazioni JIT della JVM nelle esecuzioni successive e alle normali oscillazioni di scheduling/I/O della macchina durante singole run.
4. **Scalabilità e leggerezza computazionale del Job 2:** Grazie all'automa a stati nel Mapper (che interrompe la scansione della riga CSV subito dopo la colonna 3) e all'uso di un singolo Reducer con `TreeSet` in memoria, il volume di dati trasferiti nella fase di *Shuffle & Sort* è estremamente ridotto (solo coppie `<channel_title, 1>`). Di conseguenza, nelle modalità senza YARN il tempo di elaborazione resta inferiore ai $21\text{ s}$ anche sull'intero dataset da $514,16\text{ MB}$.

## 5. Codice Sorgente (Appendice Job 2)

### `YT_job2_Driver.java`

```java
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
```

### `YT_job2_Mapper.java`

```java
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
```

### `YT_job2_Reducer.java`

```java
package yt_job_2;

import java.io.IOException;
import java.util.Iterator;
import java.util.TreeSet;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapred.MapReduceBase;
import org.apache.hadoop.mapred.OutputCollector;
import org.apache.hadoop.mapred.Reducer;
import org.apache.hadoop.mapred.Reporter;

public class YT_job2_Reducer extends MapReduceBase implements Reducer<Text, IntWritable, Text, IntWritable> {

    private int nElements = 5; // Default a 5

    private static class ChannelCount implements Comparable<ChannelCount> {
        String channel;
        int count;

        ChannelCount(String channel, int count) {
            this.channel = channel;
            this.count = count;
        }

        @Override
        public int compareTo(ChannelCount other) {
            int cmp = Integer.compare(other.count, this.count);
            if (cmp != 0) {
                return cmp;
            }
            return this.channel.compareTo(other.channel);
        }
    }

    private TreeSet<ChannelCount> top_n = new TreeSet<>();
    private OutputCollector<Text, IntWritable> savedOutput;

    @Override
    public void configure(JobConf job) {
        // Legge "yt.top.n" dal JobConf; se non presente, usa 5
        this.nElements = job.getInt("yt.top.n", 5);
    }

    @Override
    public void reduce(Text key, Iterator<IntWritable> values,
                       OutputCollector<Text, IntWritable> output,
                       Reporter reporter) throws IOException {

        this.savedOutput = output;

        int sum = 0;
        while (values.hasNext()) {
            sum += values.next().get();
        }

        top_n.add(new ChannelCount(key.toString(), sum));

        if (top_n.size() > nElements) {
            top_n.pollLast();
        }
    }

    @Override
    public void close() throws IOException {
        if (savedOutput != null) {
            for (ChannelCount item : top_n) {
                savedOutput.collect(new Text(item.channel), new IntWritable(item.count));
            }
        }
    }
}
```

# Job 3: Categoria con il Maggior Numero Medio di Visualizzazioni

## Ambiente di esecuzione - Hardware e Software

**CPU**: AMD Ryzen 7 5700U (6 Core allocati) \
**RAM**: 8 GB (8192 MB) \
**OS**: Ubuntu 25.04 (Plucky Puffin, 64-bit) - Eseguito su Oracle VirtualBox \
**Operatore**: Giuseppe Oliva

## 1. Descrizione e Pipeline MapReduce

L'obiettivo del **Job 3** è individuare il titolo della categoria YouTube (`category title`) che registra il **numero medio più alto di visualizzazioni** (`views`) all'interno delle classifiche giornaliere dei video in tendenza.

Poiché il campo `category_id` nei file CSV può corrispondere a categorie diverse a seconda della regione, il Driver separa i file in ingresso: passa a `FileInputFormat` esclusivamente i file `.csv` e carica automaticamente i file `*_category_id.json` nella **Distributed Cache** (con symlink `#name`), evitando che il Mapper sprechi risorse leggendo i file JSON come righe di input.

Anche in questo caso si adotta **un singolo job MapReduce** con un solo task di riduzione (`numReduceTasks = 1`). Il Mapper risolve il titolo della categoria tramite il JSON della regione corrispondente e aggrega globalmente per titolo (`<categoryTitle, views>`), mentre il Reducer calcola la media per ogni categoria in `reduce()` e seleziona l'unico massimo globale nella fase finale `cleanup()`, evitando un secondo job concatenato.

### Pipeline di Elaborazione

```text
Input CSV (solo file *.csv) + File JSON (*_category_id.json in Distributed Cache)
       │
       ▼
[ CategoryAvgMapper ]
- setup(): rileva la regione dal FileSplit e carica <REGIONE>_category_id.json
           (da symlink locale YARN o tramite context.getCacheFiles())
- map():
  * Scarta righe vuote e intestazione ("video_id,...")
  * Parsing CSV tramite automa a stati (gestione virgolette escaped "" e virgole interne)
  * Estrazione selettiva di trending_date (col. 1), category_id (col. 4) e views (col. 7)
  * Validazione formato data (\d{2}\.\d{2}\.\d{2}) per filtrare righe corrotte/spezzate
  * Risoluzione category_id -> categoryTitle tramite mappa JSON regionale
  * Output intermedio: <categoryTitle, views>
       │
       ▼
[ Shuffle & Sort ]
- Raggruppamento delle visualizzazioni per chiave globale (categoryTitle)
       │
       ▼
[ CategoryAvgReducer (1 Reduce Task) ]
- reduce(): somma le views e conta i video per ogni categoria, calcola la media
            e aggiorna il massimo globale (bestCategory, maxAverageViews)
- cleanup(): emissione finale della sola coppia <bestCategory, maxAverageViews>
       │
       ▼
Output HDFS (Categoria con Media Visualizzazioni più Alta)
```

## 2. Pseudocodice

Di seguito è riportata la logica algoritmica delle fasi di **Map** e **Reduce** (comprensiva delle fasi di inizializzazione `setup` e chiusura `cleanup`):

```text
// --- FASE DI MAP ---
SETUP():
    regione <- prime 2 lettere del nome del file CSV (es. "US", "GB", "DE")
    mappaCategorie <- caricaJSON(regione + "_category_id.json") // da symlink o cache

MAP(chiave, riga):
    if riga è vuota OR inizia con "video_id," then
        return

    // Estrazione selettiva con automa a stati (interruzione dopo colonna 7)
    (data, idCategoria, viewsStr) <- estraiCampiCSV(riga, colonne = [1, 4, 7])

    // Scarta righe spezzate o malformate
    if data non rispetta il formato "DD.MM.YY" then
        return

    views <- convertiInNumero(viewsStr)
    if views è valido AND views >= 0 then
        titoloCategoria <- cerca idCategoria in mappaCategorie
        emit(titoloCategoria, views)


// --- FASE DI REDUCE (eseguita su un singolo Reducer task) ---
INITIALIZE:
    bestCategory <- null
    maxAverageViews <- -1.0

REDUCE(categoryTitle, viewsList):
    sumViews <- 0
    count <- 0
    for each v in viewsList do
        sumViews <- sumViews + v
        count <- count + 1

    if count > 0 then
        avgViews <- sumViews / count
        if avgViews > maxAverageViews then
            maxAverageViews <- avgViews
            bestCategory <- categoryTitle

CLEANUP():
    if bestCategory != null then
        emit(bestCategory, maxAverageViews)
```

## 3. Risultati Ottenuti

I risultati estratti dai file di output (`part-r-00000`) mostrano la categoria con il numero medio più alto di visualizzazioni al variare delle regioni incluse nel dataset. I risultati sono risultati identici in tutte e tre le modalità di esecuzione (Locale, Pseudo-Distributed senza YARN e Pseudo-Distributed con YARN).

### Dataset 1 (`input_1`): US, GB, DE — 170,72 MB

| Dataset | Categoria Vincitrice (`category title`) | Media Visualizzazioni (`views`) |
| :--- | :--- | :---: |
| **`input_1`** | **Music** | **9.601.629,68** |

Output grezzo (`part-r-00000`):
```text
Music	9601629.684264094
```

### Dataset 2 (`input_2`): US, GB, DE, CA, FR, RU — 353,59 MB

| Dataset | Categoria Vincitrice (`category title`) | Media Visualizzazioni (`views`) |
| :--- | :--- | :---: |
| **`input_2`** | **Music** | **7.360.559,37** |

Output grezzo (`part-r-00000`):
```text
Music	7360559.370997824
```

### Dataset 3 (`input_3`): Tutte le 10 Regioni (US, GB, DE, CA, FR, RU, MX, KR, JP, IN) — 514,16 MB

| Dataset | Categoria Vincitrice (`category title`) | Media Visualizzazioni (`views`) |
| :--- | :--- | :---: |
| **`input_3`** | **Music** | **6.020.771,72** |

Output grezzo (`part-r-00000`):
```text
Music	6020771.720915463
```

**Analisi dei risultati:** In tutti e tre i dataset la categoria **Music** domina nettamente per numero medio di visualizzazioni, confermando la forte viralità globale dei video musicali ufficiali rispetto alle altre categorie. Si osserva inoltre una progressiva diminuzione della media passando da 3 regioni ($\approx 9,60$ milioni) a 6 regioni ($\approx 7,36$ milioni) fino a tutte e 10 le regioni ($\approx 6,02$ milioni): tale andamento è dovuto al fatto che i mercati anglofoni di `input_1` (US e GB) concentrano le produzioni musicali internazionali con i volumi di traffico più elevati, mentre l'inclusione di mercati regionali aggiuntivi introduce un numero maggiore di video musicali locali con visualizzazioni medie più contenute.

## 4. Analisi delle Performance (Benchmark Job 3)

Sono stati eseguiti **9 benchmark sperimentali** per il Job 3, combinando 3 dimensioni crescenti del dataset di input (`input_1`, `input_2`, `input_3`) con le 3 modalità di esecuzione Hadoop configurate (`Local Mode`, `Pseudo-Distributed senza YARN`, `Pseudo-Distributed con YARN`).

### Tabella Comparativa dei Tempi di Esecuzione (Real)

| Dataset | Regioni | Dim. (MB) | Locale Real (s) | Locale Throughput (MB/s) | Pseudo No YARN Real (s) | Pseudo No YARN Throughput (MB/s) | Pseudo Con YARN Real (s) | Pseudo Con YARN Throughput (MB/s) | Overhead YARN vs No YARN (s) | Rapporto YARN / No YARN |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`input_1`** | US, GB, DE | 170,72 | **9,813** | **17,40** | **27,361** | **6,24** | **66,434** | **2,57** | +39,073 | 2,43x |
| **`input_2`** | US, GB, DE, CA, FR, RU | 353,59 | **11,933** | **29,63** | **34,212** | **10,34** | **85,960** | **4,11** | +51,748 | 2,51x |
| **`input_3`** | Tutte (10 Regioni) | 514,16 | **14,094** | **36,48** | **42,010** | **12,24** | **91,839** | **5,60** | +49,829 | 2,19x |

### Rappresentazione Grafica dei Tempi di Esecuzione

![Confronto Tempi Real (s) per Ambiente e Dimensione Input — Job 3](img/istogramma_job_3_NEW.png)

![Andamento Tempi Real (s) al Crescere del Dataset — Job 3](img/grafico_linee_job_3_NEW.png)

### Osservazioni e Commento Critico

1. **Rallentamento in modalità Pseudo-Distributed senza YARN rispetto al Locale:** Passando dalla modalità *Locale* alla modalità *Pseudo-Distributed senza YARN*, i tempi di esecuzione aumentano. Ciò avviene perché la singola macchina virtuale deve istanziare e gestire **processi JVM separati** per simulare la rete pseudo-distribuita (in particolare i demoni HDFS `NameNode` e `DataNode`), introducendo un costo aggiuntivo di comunicazione e gestione del filesystem distribuito emulato.
2. **Impatto dell'overhead di YARN su singola macchina:** La modalità *Pseudo-Distributed con YARN* risulta sistematicamente la più lenta. Su un singolo nodo, infatti, non si sfrutta il parallelismo fisico di un vero cluster multi-nodo, ma si paga interamente l'overhead legato all'esecuzione dei demoni di gestione (`ResourceManager` e `NodeManager`), all'avvio dell'`ApplicationMaster` e alla **creazione e distruzione dei container** per ogni Map e Reduce task.
3. **Differenza minima tra `input_2` e `input_3` in modalità YARN:** La differenza contenuta nei tempi di esecuzione osservata tra `input_2` (6 regioni) e `input_3` (10 regioni) in ambiente YARN può essere spiegata dal fatto che parte dei dati e dei blocchi già elaborati nelle run precedenti rimane **salvata nella cache di sistema** (*page cache* del sistema operativo / buffer di memoria), velocizzando le operazioni di lettura su disco e attenuando l'impatto dell'aumento di dimensione del dataset.
4. **Scalabilità rispetto alla dimensione del dataset:** All'interno di ciascuna modalità, il tempo cresce in modo regolare all'aumentare delle regioni elaborate. Si nota inoltre che il rapporto `YARN / No YARN` decresce dal $2,43\text{x}$ del dataset più piccolo al $2,19\text{x}$ dell'intero dataset: ciò conferma che l'overhead di YARN ha una forte componente fissa, che tende ad ammortizzarsi man mano che il volume dei dati da elaborare aumenta.

## 5. Codice Sorgente (Appendice Job 3)

### `CategoryAvgDriver.java`

```java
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

        job.setNumReduceTasks(1);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(LongWritable.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(DoubleWritable.class);

        Path inputPath = new Path(args[0]);
        Path outputPath = new Path(args[1]);

        FileSystem fs = inputPath.getFileSystem(conf);
        if (fs.exists(inputPath) && fs.isDirectory(inputPath)) {
            for (FileStatus status : fs.listStatus(inputPath)) {
                Path filePath = status.getPath();
                String name = filePath.getName();

                if (name.endsWith(".csv")) {
                    FileInputFormat.addInputPath(job, filePath);
                } else if (name.endsWith("_category_id.json")) {
                    job.addCacheFile(new URI(filePath.toUri().toString() + "#" + name));
                }
            }
        } else {
            FileInputFormat.addInputPath(job, inputPath);
        }

        FileOutputFormat.setOutputPath(job, outputPath);

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
```

### `CategoryAvgMapper.java`

```java
package CategoryAvg;

import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.input.FileSplit;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class CategoryAvgMapper extends Mapper<LongWritable, Text, Text, LongWritable> {

    private final Map<String, String> categoryMap = new HashMap<>();
    private final Text outKey = new Text();
    private final LongWritable outValue = new LongWritable();
    private String regionPrefix = "UNKNOWN";

    private static final Pattern JSON_ITEM_PATTERN =
            Pattern.compile("\"id\"\\s*:\\s*\"([^\"]+)\".*?\"title\"\\s*:\\s*\"([^\"]+)\"", Pattern.DOTALL);

    @Override
    protected void setup(Context context) throws IOException, InterruptedException {
        FileSplit fileSplit = (FileSplit) context.getInputSplit();
        String fileName = fileSplit.getPath().getName();

        if (fileName.length() >= 2) {
            regionPrefix = fileName.substring(0, 2).toUpperCase();
        }

        String expectedJsonName = regionPrefix + "_category_id.json";

        File localSymlink = new File(expectedJsonName);
        if (localSymlink.exists() && localSymlink.isFile()) {
            try (InputStream is = new FileInputStream(localSymlink)) {
                loadCategoriesFromStream(is);
                return;
            }
        }

        URI[] cacheFiles = context.getCacheFiles();
        if (cacheFiles != null) {
            for (URI cacheUri : cacheFiles) {
                Path cachePath = new Path(cacheUri.getPath());
                if (cachePath.getName().equalsIgnoreCase(expectedJsonName)) {
                    FileSystem fs = FileSystem.get(cacheUri, context.getConfiguration());
                    try (InputStream is = fs.open(cachePath)) {
                        loadCategoriesFromStream(is);
                        return;
                    }
                }
            }
        }
    }

    private void loadCategoriesFromStream(InputStream is) throws IOException {
        StringBuilder sb = new StringBuilder();
        try (BufferedReader br = new BufferedReader(new InputStreamReader(is, StandardCharsets.UTF_8))) {
            String line;
            while ((line = br.readLine()) != null) {
                sb.append(line);
            }
        }

        Matcher matcher = JSON_ITEM_PATTERN.matcher(sb.toString());
        while (matcher.find()) {
            String id = matcher.group(1).trim();
            String title = matcher.group(2).trim();
            categoryMap.put(id, title);
        }
    }

    @Override
    public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
        String line = value.toString();

        if (line.isEmpty() || line.startsWith("video_id,")) {
            return;
        }

        boolean inQuotes = false;
        int colIndex = 0;
        StringBuilder trendingDateSb = new StringBuilder();
        StringBuilder categoryIdSb = new StringBuilder();
        StringBuilder viewsSb = new StringBuilder();

        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);

            if (c == '"') {
                if (inQuotes && i + 1 < line.length() && line.charAt(i + 1) == '"') {
                    i++;
                } else {
                    inQuotes = !inQuotes;
                }
            } else if (c == ',' && !inQuotes) {
                colIndex++;
                if (colIndex > 7) {
                    break;
                }
            } else if (colIndex == 1) {
                trendingDateSb.append(c);
            } else if (colIndex == 4) {
                categoryIdSb.append(c);
            } else if (colIndex == 7) {
                viewsSb.append(c);
            }
        }

        String dateStr = trendingDateSb.toString().trim();
        if (!dateStr.matches("\\d{2}\\.\\d{2}\\.\\d{2}")) {
            return;
        }

        String categoryId = categoryIdSb.toString().trim();
        String viewsStr = viewsSb.toString().trim();
        if (categoryId.isEmpty() || viewsStr.isEmpty()) {
            return;
        }

        try {
            long views = Long.parseLong(viewsStr);
            if (views < 0) {
                return;
            }

            String categoryTitle = categoryMap.getOrDefault(categoryId, "CategoryID_" + categoryId);
            outKey.set(categoryTitle);
            outValue.set(views);

            context.write(outKey, outValue);
        } catch (NumberFormatException e) {
        }
    }
}
```

### `CategoryAvgReducer.java`

```java
package CategoryAvg;

import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;

public class CategoryAvgReducer extends Reducer<Text, LongWritable, Text, DoubleWritable> {

    private String bestCategory = null;
    private double maxAverageViews = -1.0;

    @Override
    public void reduce(Text key, Iterable<LongWritable> values, Context context)
            throws IOException, InterruptedException {
        long sumViews = 0;
        long count = 0;

        for (LongWritable val : values) {
            sumViews += val.get();
            count++;
        }

        if (count > 0) {
            double avgViews = (double) sumViews / count;
            if (avgViews > maxAverageViews) {
                maxAverageViews = avgViews;
                bestCategory = key.toString();
            }
        }
    }

    @Override
    protected void cleanup(Context context) throws IOException, InterruptedException {
        if (bestCategory != null) {
            context.write(new Text(bestCategory), new DoubleWritable(maxAverageViews));
        }
    }
}
```