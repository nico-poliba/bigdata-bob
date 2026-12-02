# Job 2: Top 5 Canali con il Maggior Numero di Video in Tendenza
## Ambiente di esecuzione - Hardware e Software

**CPU**: Intel Core i5-4300u (Cores: 2 Threads: 4) \
**RAM**: 8GB DDR3 \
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
