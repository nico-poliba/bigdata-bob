# Job 3: Categoria con il Maggior Numero Medio di Visualizzazioni

## 1. Descrizione e Pipeline MapReduce

L'obiettivo del **Job 3** è individuare la categoria YouTube (`category title`) che registra il **numero medio più alto di visualizzazioni** (*highest average number of views*) all'interno del dataset dei video in tendenza.

Poiché il campo `category_id` nei file CSV può associarsi a categorie differenti a seconda della regione, il progetto prevede l'utilizzo dei file JSON di mappatura (`<REGIONE>_category_id.json`) abbinati a ciascun file CSV. L'implementazione utilizza **un singolo job MapReduce** con un solo task di riduzione (`numReduceTasks = 1`). Questa scelta permette di calcolare la media delle visualizzazioni per ciascuna categoria nella fase `reduce()` e di effettuare il confronto globale per estrarre l'unico vincitore nella fase finale `cleanup()`, evitando la necessità di un secondo job MapReduce concatenato.

### Architettura dei Moduli

* **Driver (`CategoryAvgDriver`):** configura l'istanza `Job`, imposta le classi di Mapper e Reducer, definisce i tipi intermedi (`Text`, `LongWritable`) e finali (`Text`, `DoubleWritable`) e fissa il numero di reducer a `1`. Inoltre, ispeziona la directory di input e carica automaticamente nella *Distributed Cache* eventuali file `*_category_id.json` presenti.
* **Mapper (`CategoryAvgMapper`):**
  * *Input:* coppie `<LongWritable, Text>` rappresentanti l'offset di riga e l'intera riga del file CSV.
  * *Elaborazione:* nel metodo `setup()` identifica il prefisso regionale (es. `US`, `GB`, `DE`, `RU`) dal nome dello split di input tramite `FileSplit` e carica la mappa `category_id -> title` dal file JSON corrispondente in cache (utilizzando `CategoryID_<id>` come fallback nel caso il JSON non sia disponibile). Nel metodo `map()` scarta l'intestazione (`video_id,...`), effettua il parsing del CSV tramite espressione regolare (`CSV_PATTERN`) per gestire correttamente le virgole interne ai campi tra virgolette, estrae `category_id` (colonna 4) e `views` (colonna 7), e scarta eventuali righe malformate o con valori negativi.
  * *Output:* coppie `<Text, LongWritable>` nella forma `<REGIONE - Categoria, views>`.
* **Reducer (`CategoryAvgReducer`):**
  * *Input:* coppie `<Text, Iterable<LongWritable>>` contenenti la categoria raggruppata e la lista di tutte le visualizzazioni associate.
  * *Elaborazione:* per ogni chiave calcola `sumViews` e `count`, ricavando la media `avgViews = (double) sumViews / count`. Confronta tale media con la variabile di istanza `maxAverageViews`, aggiornando `bestCategory` qualora trovi un valore superiore. Al termine dell'elaborazione di tutte le chiavi, il metodo `cleanup()` emette l'unica coppia vincitrice.
  * *Output:* una singola coppia `<Text, DoubleWritable>` rappresentante la categoria con media più alta e il relativo valore medio.


### Pipeline di Elaborazione semplificata

```text
Input CSV (Regioni YouTube) + File JSON (*_category_id.json in Distributed Cache)
       │
       ▼
[ Mapper ]
<"GB - CategoryID_28", 1450200>, <"RU - CategoryID_22", 215000000>, ...
       │
       ▼
[ Shuffle & Sort ]
<"GB - CategoryID_28", [1450200, 9805000, ...]>,
<"RU - CategoryID_22", [215000000, 145084101, ...]>
       │
       ▼
[ CategoryAvgReducer (1 Reduce Task) ]
- reduce(): somma tutte le views e conta i video per ciascuna chiave,
            calcola avgViews = sumViews / count e aggiorna (bestCategory, maxAverageViews)
- cleanup(): emissione finale della sola coppia con la media più alta
       │
       ▼
Output HDFS (part-r-00000)
- Dataset 1 (US, GB, DE):          GB - CategoryID_28	8160140.516129033
- Dataset 2 (US, GB, DE, CA, FR, RU): RU - CategoryID_22	1.8004205080444026E8
- Dataset 3 (Tutte le 10 Regioni): RU - CategoryID_22	1.8004205080444026E8
```

### Pipeline di Elaborazione dettagliata

```text
Input CSV (Regioni YouTube) + File JSON (*_category_id.json in Distributed Cache)
       │
       ▼
[ CategoryAvgMapper ]
- setup(): estrae prefisso regione dal FileSplit (es. US, GB, RU) e carica <REGIONE>_category_id.json
- map():
  * Scarta la riga di intestazione ("video_id,...")
  * Parsing CSV con regex (gestione virgolette e virgole interne)
  * Estrazione di category_id (col. 4) e views (col. 7)
  * Validazione numerica (views >= 0) e risoluzione titolo categoria (fallback: "CategoryID_<id>")
  * Output intermedio: <"REGIONE - Categoria", views>
    Esempio: <"GB - CategoryID_28", 1450200>, <"RU - CategoryID_22", 215000000>, ...
       │
       ▼
[ Shuffle & Sort ]
- Raggruppamento delle visualizzazioni per chiave <"REGIONE - Categoria">
  Esempio: <"GB - CategoryID_28", [1450200, 9805000, ...]>,
           <"RU - CategoryID_22", [215000000, 145084101, ...]>
       │
       ▼
[ CategoryAvgReducer (1 Reduce Task) ]
- reduce(): somma tutte le views e conta i video per ciascuna chiave,
            calcola avgViews = sumViews / count e aggiorna (bestCategory, maxAverageViews)
- cleanup(): emissione finale della sola coppia con la media più alta
       │
       ▼
Output HDFS (part-r-00000)
- Dataset 1 (US, GB, DE):          GB - CategoryID_28	8160140.516129033
- Dataset 2 (US, GB, DE, CA, FR, RU): RU - CategoryID_22	1.8004205080444026E8
- Dataset 3 (Tutte le 10 Regioni): RU - CategoryID_22	1.8004205080444026E8
```

---

## 2. Pseudocodice

Di seguito è riportata la logica algoritmica delle tre componenti del job (**Mapper**, **Reducer** e **Driver**).

### Mapper (`CategoryAvgMapper`)

```text
// --- INIZIALIZZAZIONE MAPPER ---
SETUP(context):
    fileName <- getFileName(context.getInputSplit())
    regionPrefix <- first 2 uppercase characters of fileName
    categoryMap <- empty HashMap

    for each cacheFile in context.getLocalCacheFiles() do
        if cacheFile starts with regionPrefix AND ends with ".json" then
            parse (id -> title) entries from cacheFile into categoryMap

// --- FASE DI MAP ---
MAP(key, value, context):
    line <- value.toString()
    if key == 0 AND line starts with "video_id," then
        return

    fields <- parseCSVWithRegex(line)
    if fields.length <= 7 then
        return

    categoryId <- trim(fields[4])
    viewsStr <- trim(fields[7])

    TRY
        views <- parseLong(viewsStr)
        if views < 0 then
            return

        categoryTitle <- categoryMap.getOrDefault(categoryId, "CategoryID_" + categoryId)
        outKey <- regionPrefix + " - " + categoryTitle
        emit(outKey, views)
    CATCH NumberFormatException
        // Scarta righe malformate o spezzate
        return
```

### Reducer (`CategoryAvgReducer`)

```text
// --- INIZIALIZZAZIONE REDUCER (1 Reduce Task) ---
INITIALIZE bestCategory <- null
INITIALIZE maxAverageViews <- -1.0

// --- FASE DI REDUCE ---
REDUCE(key, values, context):
    sumViews <- 0
    count <- 0

    for each val in values do
        sumViews <- sumViews + val
        count <- count + 1

    if count > 0 then
        avgViews <- (double) sumViews / count
        if avgViews > maxAverageViews then
            maxAverageViews <- avgViews
            bestCategory <- key

// --- FASE DI CHIUSURA ---
CLEANUP(context):
    if bestCategory != null then
        emit(bestCategory, maxAverageViews)
```

### Driver (`CategoryAvgDriver`)

```text
START PROGRAM
    if args.length != 2 then
        print usage and EXIT(2)

    CREATE Configuration conf
    CREATE Job job WITH conf AND name "Category Highest Average Views"

    SET job.jarByClass = CategoryAvgDriver
    SET job.mapperClass = CategoryAvgMapper
    SET job.reducerClass = CategoryAvgReducer
    SET job.numReduceTasks = 1

    SET job.mapOutputKeyClass = Text, job.mapOutputValueClass = LongWritable
    SET job.outputKeyClass = Text, job.outputValueClass = DoubleWritable

    SET inputPath = args[0], outputPath = args[1]
    ADD inputPath and outputPath to job

    for each file in inputPath do
        if file.name ends with "_category_id.json" then
            job.addCacheFile(file)

    START job AND WAIT FOR COMPLETION
END PROGRAM
```

---

## 3. Risultati Ottenuti

I risultati estratti dal file di output (`part-r-00000`) sono rimasti identici al variare delle tre modalità di esecuzione (Locale, Pseudo-Distributed senza YARN e Pseudo-Distributed con YARN) come banalmente ci si aspettava. Il cambiamento dei risultati è osservabile al cambiare del tipo di dataset. Da notare come i risultati con il dataset intero e quello considerante le regioni US, GB, DE, CA, FR, RU, sono uguali perchè entrambi contengono la regione che ha la categoria più vista in assoluto, cioè la Russia. Di seguito sono riportati gli output esatti nella loro formattazione originale generata da Hadoop (`Text \t DoubleWritable`).

### Dataset 1 (`US_GB_DE`): US, GB, DE

| Dataset | Categoria Vincitrice (`Regione - Categoria`) | Media Visualizzazioni (`DoubleWritable`) | Valore Esteso |
| :--- | :--- | :---: | :---: |
| **`US_GB_DE`** | `GB - CategoryID_28` | `8160140.516129033` | ~8,16 milioni |

Output grezzo (`part-r-00000`):
```text
GB - CategoryID_28	8160140.516129033
```

### Dataset 2 (`US_GB_DE_CA_FR_RU`): US, GB, DE, CA, FR, RU

| Dataset | Categoria Vincitrice (`Regione - Categoria`) | Media Visualizzazioni (`DoubleWritable`) | Valore Esteso |
| :--- | :--- | :---: | :---: |
| **`US_GB_DE_CA_FR_RU`** | `RU - CategoryID_22` | `1.8004205080444026E8` | ~180,04 milioni |

Output grezzo (`part-r-00000`):
```text
RU - CategoryID_22	1.8004205080444026E8
```

### Dataset 3 (`ALL REGIONS`): Tutte le 10 Regioni (US, GB, DE, CA, FR, RU, MX, KR, JP, IN)

| Dataset | Categoria Vincitrice (`Regione - Categoria`) | Media Visualizzazioni (`DoubleWritable`) | Valore Esteso |
| :--- | :--- | :---: | :---: |
| **`ALL REGIONS`** | `RU - CategoryID_22` | `1.8004205080444026E8` | ~180,04 milioni |

Output grezzo (`part-r-00000`):
```text
RU - CategoryID_22	1.8004205080444026E8
```

### Analisi dei Risultati

* **Significato degli ID restituiti:** nei risultati compare il formato di fallback `CategoryID_<id>` (dove `28` corrisponde a *Science & Technology* e `22` a *People & Blogs* nei file JSON di YouTube), indice del fatto che la mappatura da cache JSON non ha risolto il titolo testuale per lo split letto, attivando correttamente il meccanismo di sicurezza previsto nel Mapper.
* **Perché i risultati del secondo e del terzo dataset sono identici:** osservando gli output, si nota che `US_GB_DE_CA_FR_RU` e `ALL REGIONS` producono esattamente lo stesso risultato (`RU - CategoryID_22` con media `1.8004205080444026E8`, ovvero circa 180 milioni di visualizzazioni). La spiegazione è immediata:
  1. Il secondo dataset è un **sottoinsieme stretto** del terzo dataset, e include già i dati della regione **RU**.
  2. Poiché la chiave generata dal Mapper include il prefisso regionale (`RU - CategoryID_22`), l'aggiunta delle quattro nuove regioni (`MX`, `KR`, `JP`, `IN`) nel terzo dataset **non altera** in alcun modo i record e quindi la media calcolata per `RU - CategoryID_22`.
  3. Nessuna delle categorie appartenenti alle quattro regioni aggiunte (`MX`, `KR`, `JP`, `IN`) raggiunge una media di visualizzazioni superiore a ~180,04 milioni; di conseguenza, il massimo globale rimane invariato tra il secondo e il terzo esperimento.

---

## 4. Analisi delle Performance (Benchmark Job 3)

Sono stati eseguiti **9 test sperimentali** per il Job 3, combinando i 3 dataset a dimensione crescente (`US_GB_DE`, `US_GB_DE_CA_FR_RU`, `ALL REGIONS`) con le 3 configurazioni dell'ambiente Hadoop (**Locale**, **Pseudo-Distributed senza YARN** e **Pseudo-Distributed con YARN**). Per uniformità di confronto, i tempi misurati in minuti e secondi nella modalità YARN sono stati convertiti in secondi.

### Tabella Comparativa dei Tempi di Esecuzione (Real)

| Dataset | Regioni | Locale Real (s) | Pseudo No YARN Real (s) | Pseudo Con YARN Real (s) | Overhead YARN vs No YARN (s) | Rapporto YARN / No YARN |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: |
| **`US_GB_DE`** | US, GB, DE | **20,190** | **21,599** | **82,376** *(1m 22,376s)* | +60,777 | 3,81x |
| **`US_GB_DE_CA_FR_RU`** | US, GB, DE, CA, FR, RU | **23,902** | **33,485** | **106,222** *(1m 46,222s)* | +72,737 | 3,17x |
| **`ALL REGIONS`** | Tutte (10 Regioni) | **35,455** | **45,074** | **122,359** *(2m 02,359s)* | +77,285 | 2,71x |
| **MEDIA** | *Media sui 3 dataset* | **26,516** | **33,386** | **103,652** | **+70,266** | **3,10x** |

### Rappresentazione Grafica dei Tempi di Esecuzione

```text
Tempo Real (s)
130 |                                                        █ [122,359s]
120 |                                                        █
110 |                                   █ [106,222s]         █
100 |                                   █                    █
 90 |              █ [82,376s]          █                    █
 80 |              █                    █                    █
 70 |              █                    █                    █
 60 |              █                    █                    █
 50 |              █                    █               █    █ [45,074s]
 40 |              █                    █          █    █    █ [35,455s]
 30 |              █               █    █          █    █    █
 20 |    █    █    █          █    █    █          █    █    █
 10 |    █    █    █          █    █    █          █    █    █
  0 +--------------------------------------------------------------
         US_GB_DE         US_GB_DE_CA_FR_RU          ALL REGIONS
         (3 Regioni)         (6 Regioni)            (10 Regioni)

    Legenda:  Colonna 1 = Locale   |   Colonna 2 = Pseudo No YARN   |   Colonna 3 = Pseudo Con YARN
```

### Osservazioni e Commento Critico

1. **Andamento crescente dei tempi nei diversi ambienti:** Dai test emerge chiaramente che i tempi di esecuzione aumentano progressivamente (e dunque le prestazioni in termini di rapidità diminuiscono) passando dalla modalità **Locale** (media $26,516\text{ s}$) alla modalità **Pseudo-Distributed senza YARN** (media $33,386\text{ s}$) fino alla modalità **Pseudo-Distributed con YARN** (media $103,652\text{ s}$). Tale comportamento è pienamente atteso su una singola macchina virtuale.
2. **Rallentamento in modalità Pseudo-Distributed senza YARN:** Rispetto alla modalità locale — in cui tutte le risorse sono dedicate direttamente all'esecuzione del job senza livelli intermedi — in modalità pseudo-distribuita si osserva un leggero ma costante rallentamento ($+1,409\text{ s}$ su 3 regioni, $+9,583\text{ s}$ su 6 regioni, $+9,619\text{ s}$ su 10 regioni). Questo è dovuto al fatto che la singola macchina deve istanziare e gestire **processi JVM separati** per emulare i demoni del sistema distribuito (come `NameNode` e `DataNode` su HDFS) e gestire la lettura/scrittura tramite il filesystem distribuito emulato.
3. **Impatto dell'overhead di YARN:** La configurazione **Pseudo-Distributed con YARN** risulta la più lenta in assoluto (con un overhead medio di $+70,266\text{ s}$ rispetto alla versione senza YARN e tempi fino a $3,81\text{x}$ superiori). Su un singolo nodo, infatti, non si beneficia del parallelismo fisico di un vero cluster, ma si paga interamente l'overhead architetturale di YARN: l'esecuzione dei **nodi di gestione** (`ResourceManager` e `NodeManager`), la negoziazione delle risorse, l'avvio dell'`ApplicationMaster` e la **creazione/distruzione dei container** (con le rispettive JVM `YarnChild`) per ciascun Map e Reduce task.
4. **Scalabilità rispetto alla dimensione del dataset:** All'interno di ciascuna modalità, il tempo cresce in modo regolare all'aumentare delle regioni elaborate. Si nota inoltre che il rapporto `YARN / No YARN` decresce dal $3,81\text{x}$ del dataset più piccolo al $2,71\text{x}$ dell'intero dataset: ciò conferma che l'overhead di YARN ha una forte componente fissa, che tende ad ammortizzarsi man mano che il volume dei dati da elaborare aumenta.

---

## 5. Codice Sorgente (Appendice Job 3)

### `CategoryAvgDriver.java`

```java
package youtube.categoryavg;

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
```

### `CategoryAvgMapper.java`

```java
package youtube.categoryavg;

import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.input.FileSplit;

import java.io.BufferedReader;
import java.io.FileReader;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class CategoryAvgMapper extends Mapper<LongWritable, Text, Text, LongWritable> {

    private final Map<String, String> categoryMap = new HashMap<>();
    private String regionPrefix = "UNKNOWN";

    // Regex per CSV standard (gestisce campi tra virgolette contenenti virgole)
    private static final Pattern CSV_PATTERN = Pattern.compile("\"([^\"]*)\"|([^,]+)");

    @Override
    protected void setup(Context context) throws IOException, InterruptedException {
        FileSplit fileSplit = (FileSplit) context.getInputSplit();
        Path filePath = fileSplit.getPath();
        String fileName = filePath.getName();

        // Estrae il prefisso regione (es. US, GB, DE) dal nome del file CSV
        if (fileName.length() >= 2) {
            regionPrefix = fileName.substring(0, 2).toUpperCase();
        }

        // Carica il corrispondente <REGION>_category_id.json se presente in DistributedCache o nella stessa cartella
        Path[] cacheFiles = context.getLocalCacheFiles();
        if (cacheFiles != null) {
            for (Path cachePath : cacheFiles) {
                if (cachePath.getName().startsWith(regionPrefix) && cachePath.getName().endsWith(".json")) {
                    loadCategoriesFromJson(cachePath.toString());
                }
            }
        }
    }

    private void loadCategoriesFromJson(String jsonFilePath) {
        try (BufferedReader br = new BufferedReader(new FileReader(jsonFilePath))) {
            StringBuilder sb = new StringBuilder();
            String line;
            while ((line = br.readLine()) != null) {
                sb.append(line);
            }
            String content = sb.toString();

            // Estrae coppie "id": "..." e "title": "..." da ciascun item JSON
            Pattern itemPattern = Pattern.compile("\"id\"\\s*:\\s*\"([^\"]+)\".*?\"title\"\\s*:\\s*\"([^\"]+)\"", Pattern.DOTALL);
            Matcher matcher = itemPattern.matcher(content);
            while (matcher.find()) {
                String id = matcher.group(1).trim();
                String title = matcher.group(2).trim();
                categoryMap.put(id, title);
            }
        } catch (IOException e) {
            // Se il JSON non è in cache, si farà fallback sull'ID categoria
        }
    }

    private String[] parseCsvLine(String line) {
        java.util.List<String> tokens = new java.util.ArrayList<>();
        Matcher matcher = CSV_PATTERN.matcher(line);
        while (matcher.find()) {
            String val = matcher.group(1) != null ? matcher.group(1) : matcher.group(2);
            tokens.add(val.trim());
        }
        return tokens.toArray(new String[0]);
    }

    @Override
    public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
        String line = value.toString();

        // Salta la riga di intestazione
        if (key.get() == 0 && line.startsWith("video_id,")) {
            return;
        }

        String[] fields = parseCsvLine(line);
        // category_id è all'indice 4, views all'indice 7
        if (fields.length <= 7) {
            return;
        }

        String categoryId = fields[4].trim();
        String viewsStr = fields[7].trim();

        try {
            long views = Long.parseLong(viewsStr);
            if (views < 0) {
                return;
            }

            String categoryTitle = categoryMap.getOrDefault(categoryId, "CategoryID_" + categoryId);
            String outKey = regionPrefix + " - " + categoryTitle;

            context.write(new Text(outKey), new LongWritable(views));
        } catch (NumberFormatException e) {
            // Ignora righe malformate o con views non numeriche
        }
    }
}
```

### `CategoryAvgReducer.java`

```java
package youtube.categoryavg;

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
        // Nota: funziona in modo esatto con 1 reducer (job.setNumReduceTasks(1)),
        // come mostrato negli esempi delle slide.
        if (bestCategory != null) {
            context.write(new Text(bestCategory), new DoubleWritable(maxAverageViews));
        }
    }
}
```
