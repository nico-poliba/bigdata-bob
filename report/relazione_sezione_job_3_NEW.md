# Job 3: Categoria con il Maggior Numero Medio di Visualizzazioni

## Ambiente di esecuzione - Hardware e Software

**CPU**: AMD Ryzen 7 5700U - Limitazione a 6 core \
**RAM**: 8192 MB \
**OS**: Ubuntu 25.04 (Plucky Puffin) (64 bit) - Eseguito su Oracle VirtualBox \
**Operatore**: Giuseppe Oliva

## 1. Descrizione e Pipeline MapReduce

L'obiettivo del **Job 3** è individuare il titolo della categoria YouTube (`category title`) che registra il **numero medio più alto di visualizzazioni** (`views`) all'interno delle classifiche giornaliere dei video in tendenza.

Poiché il campo `category_id` nei file CSV può corrispondere a categorie diverse a seconda della regione, il Driver separa i file in ingresso: passa a `FileInputFormat` esclusivamente i file `.csv` e carica automaticamente i file `*_category_id.json` nella **Distributed Cache** (con symlink `#name`), evitando che il Mapper sprechi risorse leggendo i file JSON come righe di input.

Anche in questo caso si adotta **un singolo job MapReduce** con un solo task di riduzione (`numReduceTasks = 1`). Il Mapper risolve il titolo della categoria tramite il JSON della regione corrispondente e aggrega globalmente per titolo (`<categoryTitle, views>`), mentre il Reducer calcola la media per ogni categoria in `reduce()` e seleziona l'unico massimo globale nella fase finale `cleanup()`, evitando un secondo job concatenato.

### Pipeline di Elaborazione semplificata

```text
Input CSV (solo file *.csv) + File JSON (*_category_id.json in Distributed Cache)
       │
       ▼
[ CategoryAvgMapper ]
- setup(): carica <REGIONE>_category_id.json dalla Distributed Cache
- map(): estrae (category_id, views) via automa a stati, valida trending_date e risolve category_id -> categoryTitle
  Esempio output: <"Music", 12450300>, <"Entertainment", 1450200>, <"Music", 6820100>, ...
       │
       ▼
[ Shuffle & Sort ]
<"Entertainment", [1450200, 980500, ...]>,
<"Music", [12450300, 6820100, ...]>
       │
       ▼
[ CategoryAvgReducer (1 Reduce Task) ]
- reduce(): somma tutte le views e conta i video per ciascuna categoria,
            calcola avgViews = sumViews / count e aggiorna (bestCategory, maxAverageViews)
- cleanup(): emissione finale della sola coppia con la media più alta
       │
       ▼
Output HDFS (part-r-00000)
- Dataset 1 (US, GB, DE):             Music	9601629.684264094
- Dataset 2 (US, GB, DE, CA, FR, RU): Music	7360559.370997824
- Dataset 3 (Tutte le 10 Regioni):    Music	6020771.720915463
```

### Pipeline di Elaborazione in dettaglio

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
| **`GB_US_DE`** | **Music** | **9.601.629,68** |

Output grezzo (`part-r-00000`):
```text
Music	9601629.684264094
```

### Dataset 2 (`input_2`): US, GB, DE, CA, FR, RU — 353,59 MB

| Dataset | Categoria Vincitrice (`category title`) | Media Visualizzazioni (`views`) |
| :--- | :--- | :---: |
| **`GB_US_DE_CA_FR_RU`** | **Music** | **7.360.559,37** |

Output grezzo (`part-r-00000`):
```text
Music	7360559.370997824
```

### Dataset 3 (`input_3`): Tutte le 10 Regioni (US, GB, DE, CA, FR, RU, MX, KR, JP, IN) — 514,16 MB

| Dataset | Categoria Vincitrice (`category title`) | Media Visualizzazioni (`views`) |
| :--- | :--- | :---: |
| **`ALL_REGIONS`** | **Music** | **6.020.771,72** |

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
| **`input_1`** | US, GB, DE | 170,72 | **9,813** | **17,40** | **27,361** | **6,24** | **66,434** | **2,57** | 39,07 | 2,43x |
| **`input_2`** | US, GB, DE, CA, FR, RU | 353,59 | **11,933** | **29,63** | **34,212** | **10,34** | **85,96** | **4,11** | 51,75 | 2,51x |
| **`input_3`** | Tutte (10 Regioni) | 514,16 | **14,094** | **36,48** | **42,01** | **12,24** | **91,839** | **5,60** | 49,83 | 2,19x |

### Rappresentazione Grafica dei Tempi di Esecuzione

![Confronto Tempi Real (s) per Ambiente e Dimensione Input — Job 3](Gemini_Generated_Image_f7rrymf7rrymf7rr.png)

![Andamento Tempi Real (s) al Crescere del Dataset — Job 3](Gemini_Generated_Image_f7rrymf7rrymf7rr(1).png)

### Osservazioni e Commento Critico

1. **Rallentamento in modalità Pseudo-Distributed senza YARN rispetto al Locale:** Passando dalla modalità *Locale* alla modalità *Pseudo-Distributed senza YARN*, i tempi di esecuzione aumentano. Ciò avviene perché la singola macchina virtuale deve istanziare e gestire **processi JVM separati** per simulare la rete pseudo-distribuita (in particolare i demoni HDFS `NameNode` e `DataNode`), introducendo un costo aggiuntivo di comunicazione e gestione del filesystem distribuito emulato.
2. **Impatto dell'overhead di YARN su singola macchina:** La modalità *Pseudo-Distributed con YARN* risulta sistematicamente la più lenta. Su un singolo nodo, infatti, non si sfrutta il parallelismo fisico di un vero cluster multi-nodo, ma si paga interamente l'overhead legato all'esecuzione dei demoni di gestione (`ResourceManager` e `NodeManager`), all'avvio dell'`ApplicationMaster` e alla **creazione e distruzione dei container** per ogni Map e Reduce task.
3. **Differenza minima tra `input_2` e `input_3` in modalità YARN:** La differenza contenuta nei tempi di esecuzione osservata tra `input_2` (6 regioni) e `input_3` (10 regioni) in ambiente YARN può essere spiegata dal fatto che parte dei dati e dei blocchi già elaborati nelle run precedenti rimane **salvata nella cache di sistema** (*page cache* del sistema operativo / buffer di memoria), velocizzando le operazioni di lettura su disco e attenuando l'impatto dell'aumento di dimensione del dataset.
4. **Scalabilità rispetto alla dimensione del dataset:** All'interno di ciascuna modalità, il tempo cresce in modo più o meno regolare all'aumentare delle regioni elaborate. Si nota inoltre che il rapporto `YARN / No YARN` decresce dal $2,43\text{x}$ del dataset più piccolo al $2,19\text{x}$ dell'intero dataset: ciò conferma che l'overhead di YARN ha una forte componente fissa, che tende ad ammortizzarsi man mano che il volume dei dati da elaborare aumenta.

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

        // 1 Reducer per confrontare tutte le medie globalmente in cleanup()
        job.setNumReduceTasks(1);

        // Tipi intermedi emessi dal Mapper
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(LongWritable.class);

        // Tipi finali emessi dal Reducer
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(DoubleWritable.class);

        Path inputPath = new Path(args[0]);
        Path outputPath = new Path(args[1]);

        FileSystem fs = inputPath.getFileSystem(conf);
        if (fs.exists(inputPath) && fs.isDirectory(inputPath)) {
            for (FileStatus status : fs.listStatus(inputPath)) {
                Path filePath = status.getPath();
                String name = filePath.getName();

                // Passa al Mapper SOLO i file CSV, evitando di leggere i JSON come input
                if (name.endsWith(".csv")) {
                    FileInputFormat.addInputPath(job, filePath);
                } else if (name.endsWith("_category_id.json")) {
                    // Carica i JSON nella Distributed Cache con symlink #name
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

    // Estrae coppie "id": "..." e "title": "..." da ciascun item JSON
    private static final Pattern JSON_ITEM_PATTERN =
            Pattern.compile("\"id\"\\s*:\\s*\"([^\"]+)\".*?\"title\"\\s*:\\s*\"([^\"]+)\"", Pattern.DOTALL);

    @Override
    protected void setup(Context context) throws IOException, InterruptedException {
        FileSplit fileSplit = (FileSplit) context.getInputSplit();
        String fileName = fileSplit.getPath().getName();

        // Estrae il prefisso regione (es. US, GB, DE, RU) dal nome del file CSV
        if (fileName.length() >= 2) {
            regionPrefix = fileName.substring(0, 2).toUpperCase();
        }

        String expectedJsonName = regionPrefix + "_category_id.json";

        // 1. Prova prima a leggere il symlink locale creato da YARN (#name)
        File localSymlink = new File(expectedJsonName);
        if (localSymlink.exists() && localSymlink.isFile()) {
            try (InputStream is = new FileInputStream(localSymlink)) {
                loadCategoriesFromStream(is);
                return;
            }
        }

        // 2. Fallback compatibile con LocalJobRunner / HDFS tramite API non deprecata getCacheFiles()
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

        // Salta righe vuote e riga di intestazione
        if (line.isEmpty() || line.startsWith("video_id,")) {
            return;
        }

        // Automa a stati per estrarre selettivamente:
        // colIndex 1 -> trending_date (per filtrare righe spezzate)
        // colIndex 4 -> category_id
        // colIndex 7 -> views
        boolean inQuotes = false;
        int colIndex = 0;
        StringBuilder trendingDateSb = new StringBuilder();
        StringBuilder categoryIdSb = new StringBuilder();
        StringBuilder viewsSb = new StringBuilder();

        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);

            if (c == '"') {
                // Gestione virgolette escaped ("") interne ai campi
                if (inQuotes && i + 1 < line.length() && line.charAt(i + 1) == '"') {
                    i++;
                } else {
                    inQuotes = !inQuotes;
                }
            } else if (c == ',' && !inQuotes) {
                colIndex++;
                if (colIndex > 7) {
                    break; // Abbiamo già tutti i campi necessari
                }
            } else if (colIndex == 1) {
                trendingDateSb.append(c);
            } else if (colIndex == 4) {
                categoryIdSb.append(c);
            } else if (colIndex == 7) {
                viewsSb.append(c);
            }
        }

        // Filtro anti-righe spezzate (es. descrizioni su più righe)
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

            // Risolve il titolo categoria dal JSON della regione e aggrega globalmente per titolo
            String categoryTitle = categoryMap.getOrDefault(categoryId, "CategoryID_" + categoryId);
            outKey.set(categoryTitle);
            outValue.set(views);

            context.write(outKey, outValue);
        } catch (NumberFormatException e) {
            // Ignora righe con views non numeriche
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
