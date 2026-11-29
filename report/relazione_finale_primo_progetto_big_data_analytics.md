# Relazione Finale — Primo Progetto di Big Data Analytics

**Corso:** Big Data Analytics (A.A. 2026/2027) — Politecnico di Bari  
**Dataset di riferimento:** YouTube Trending Videos ([Kaggle — datasnaek/youtube-new](https://www.kaggle.com/datasets/datasnaek/youtube-new))  
**Repository GitHub (Codice Sorgente e Report):** [https://github.com/nico-poliba/bigdata-bob](https://github.com/nico-poliba/bigdata-bob)  
**Gruppo di lavoro:** Vito Stefano Birardi (Job 1), Nicolas Bellomo (Job 2), Giuseppe Oliva (Job 3)  
**Scadenza:** 30 Novembre 2026

---

## Sommario

- [1. Introduzione, Dataset e Ambiente Sperimentale](#1-introduzione-dataset-e-ambiente-sperimentale)
  - [1.1 Informazioni Preliminari e Obiettivi del Progetto](#11-informazioni-preliminari-e-obiettivi-del-progetto)
  - [1.2 Formato del Dataset Assegnato](#12-formato-del-dataset-assegnato)
  - [1.3 Processamento dei Dataset e Configurazioni di Test](#13-processamento-dei-dataset-e-configurazioni-di-test)
  - [1.4 Riepilogo Hardware e Software degli Ambienti di Esecuzione](#14-riepilogo-hardware-e-software-degli-ambienti-di-esecuzione)
- [2. Job 1: Individuazione dei Video con Numero di Dislikes Maggiore dei Likes](#2-job-1-individuazione-dei-video-con-numero-di-dislikes-maggiore-dei-likes)
  - [2.1 Descrizione e Pipeline MapReduce](#21-descrizione-e-pipeline-mapreduce)
  - [2.2 Pseudocodice (Job 1)](#22-pseudocodice-job-1)
  - [2.3 Risultati Ottenuti (Job 1)](#23-risultati-ottenuti-job-1)
  - [2.4 Analisi delle Performance (Benchmark Job 1)](#24-analisi-delle-performance-benchmark-job-1)
- [3. Job 2: Top 5 Canali con il Maggior Numero di Video in Tendenza](#3-job-2-top-5-canali-con-il-maggior-numero-di-video-in-tendenza)
  - [3.1 Descrizione e Pipeline MapReduce](#31-descrizione-e-pipeline-mapreduce)
  - [3.2 Pseudocodice (Job 2)](#32-pseudocodice-job-2)
  - [3.3 Risultati Ottenuti (Job 2)](#33-risultati-ottenuti-job-2)
  - [3.4 Analisi delle Performance (Benchmark Job 2)](#34-analisi-delle-performance-benchmark-job-2)
- [4. Job 3: Categoria con il Maggior Numero Medio di Visualizzazioni](#4-job-3-categoria-con-il-maggior-numero-medio-di-visualizzazioni)
  - [4.1 Descrizione e Pipeline MapReduce](#41-descrizione-e-pipeline-mapreduce)
  - [4.2 Pseudocodice (Job 3)](#42-pseudocodice-job-3)
  - [4.3 Risultati Ottenuti (Job 3)](#43-risultati-ottenuti-job-3)
  - [4.4 Analisi delle Performance (Benchmark Job 3)](#44-analisi-delle-performance-benchmark-job-3)
- [5. Analisi Comparativa delle Performance (27 Benchmark)](#5-analisi-comparativa-delle-performance-27-benchmark)
  - [5.1 Tabella Riepilogativa dei 27 Benchmark](#51-tabella-riepilogativa-dei-27-benchmark)
  - [5.2 Discussione Critica Trasversale](#52-discussione-critica-trasversale)
- [6. Appendice: Codice Sorgente](#6-appendice-codice-sorgente)
  - [6.1 Sorgenti Job 1](#61-sorgenti-job-1)
  - [6.2 Sorgenti Job 2](#62-sorgenti-job-2)
  - [6.3 Sorgenti Job 3](#63-sorgenti-job-3)

---

## 1. Introduzione, Dataset e Ambiente Sperimentale

### 1.1 Informazioni Preliminari e Obiettivi del Progetto

In questo progetto viene analizzato il dataset **Trending YouTube Video Statistics**, una raccolta giornaliera dei video di tendenza (*top trending videos*) pubblicati su YouTube nell'arco di diversi mesi. I dati coprono dieci regioni geografiche — **US, GB, DE, CA, FR** (Stati Uniti, Gran Bretagna, Germania, Canada, Francia) e **RU, MX, KR, JP, IN** (Russia, Messico, Corea del Sud, Giappone, India) — con fino a 200 video in tendenza registrati ogni giorno per ciascuna regione.

I job MapReduce progettati e implementati mediante il framework **Apache Hadoop** sono tre:

1. **Job 1:** restituire i titoli dei video (`title`) per i quali il numero di *dislike* è strettamente maggiore del numero di *like* ($\text{dislikes} > \text{likes}$);
2. **Job 2:** restituire i cinque canali (`channel_title`) con il maggior numero di presenze nelle classifiche dei video in tendenza;
3. **Job 3:** restituire il titolo della categoria (`category title`) con il numero medio più alto di visualizzazioni (`views`), integrando i dati con i file JSON regionali.

**Tutti i codici sorgente, i file di configurazione e i materiali del report sono consultabili sul repository GitHub ufficiale del progetto:** [https://github.com/nico-poliba/bigdata-bob](https://github.com/nico-poliba/bigdata-bob).

### 1.2 Formato del Dataset Assegnato

Ogni regione è rappresentata da un file in formato **CSV** (`<REGIONE>videos.csv`) contenente i metadati e le metriche di interazione dei video, affiancato da un file **JSON** (`<REGIONE>_category_id.json`) necessario per associare ciascun identificativo numerico di categoria (`category_id`) al corrispondente titolo testuale, poiché tale mappatura può variare da regione a regione.

Di seguito è riportato un esempio del formato dei record con i principali campi di interesse utilizzati dai job del progetto:

| `video_id` | `trending_date` | `title` | `channel_title` | `category_id` | `views` | `likes` | `dislikes` |
| :--- | :---: | :--- | :--- | :---: | :---: | :---: | :---: |
| `2kyS6SvSYSE` | `17.14.11` | `WE WANT TO TALK ABOUT OUR MARRIAGE` | `CaseyNeistat` | `22` | `748374` | `57527` | `2966` |

*Tabella 1: Esempio di record del dataset Trending YouTube Video Statistics (colonne principali).*

Oltre ai campi mostrati in tabella, ogni record include ulteriori attributi quali `publish_time`, `tags`, `comment_count`, `thumbnail_link`, flag di controllo (`comments_disabled`, `ratings_disabled`, `video_error_or_removed`) e `description`.

### 1.3 Processamento dei Dataset e Configurazioni di Test

I dati di ingresso sono organizzati in file separati per singola regione (10 file CSV e 10 file JSON). Per valutare la scalabilità delle implementazioni MapReduce e confrontare i tempi di esecuzione nei diversi ambienti Hadoop, il dataset è stato suddiviso in **tre sottoinsiemi di dimensione crescente**:

* **Dataset 1 (`input_1` — 3 Regioni, $170,72\text{ MB}$):** record relativi a `US, GB, DE` ($120.705$ record validi);
* **Dataset 2 (`input_2` — 6 Regioni, $353,59\text{ MB}$):** record relativi a `US, GB, DE, CA, FR, RU` ($243.049$ record validi);
* **Dataset 3 (`input_3` — 10 Regioni, $514,16\text{ MB}$):** l'intero dataset completo `US, GB, DE, CA, FR, RU, MX, KR, JP, IN` ($375.942$ record validi).

Ciascun job è stato testato su **tre configurazioni di esecuzione Hadoop**, per un totale complessivo di **27 benchmark** ($3 \text{ job} \times 3 \text{ dataset} \times 3 \text{ modalità}$):
1. **Locale (*Local Mode*):** esecuzione su singola JVM tramite `LocalJobRunner` con lettura e scrittura su filesystem locale.
2. **Pseudo-Distributed senza YARN (`Pseudo_NoYARN`):** esecuzione tramite `LocalJobRunner` appoggiata su HDFS distribuito emulato in locale (`NameNode` e `DataNode`).
3. **Pseudo-Distributed con YARN (`Pseudo_ConYARN`):** esecuzione completa con gestione distribuita delle risorse e dei container tramite `ResourceManager`, `NodeManager` e `ApplicationMaster` su HDFS.

Durante la fase di lettura nei Mapper non è stato necessario modificare fisicamente i file sorgente, ma sono state introdotte operazioni di pulizia e validazione direttamente in fase di *parsing*: in particolare, la rimozione delle righe di intestazione (`video_id,...`), la gestione corretta dei campi racchiusi tra virgolette contenenti virgole interne e lo scarto di eventuali righe corrotte o spezzate su più linee (dovute a caratteri di nuova riga presenti nelle descrizioni dei video).

### 1.4 Riepilogo Hardware e Software degli Ambienti di Esecuzione

| Job | Operatore | CPU | RAM | Sistema Operativo / Ambiente |
| :---: | :--- | :--- | :---: | :--- |
| **Job 1** | Vito Stefano Birardi | Intel Core i5-7200U (4 Core) | 8 GB DDR3 | openSUSE Tumbleweed (Linux 7.3.5-1-default) |
| **Job 2** | Nicolas Bellomo | Intel Core i5-4300U (2 Core, 4 Thread) | 8 GB DDR3 | Ubuntu 26.04.1 LTS (Host nativo) |
| **Job 3** | Giuseppe Oliva | AMD Ryzen 7 5700U (6 Core allocati) | 8192 MB | Ubuntu 25.04 (Plucky Puffin, 64-bit) su Oracle VirtualBox |

---

## 2. Job 1: Individuazione dei Video con Numero di Dislikes Maggiore dei Likes

**Operatore:** Vito Stefano Birardi  
**Ambiente di esecuzione:** Intel Core i5-7200U (4 Core), 8 GB DDR3, openSUSE Tumbleweed (Linux 7.3.5-1-default)

### 2.1 Descrizione e Pipeline MapReduce

L'obiettivo del **Job 1** è individuare i titoli dei video YouTube (`title`) che, all'interno delle classifiche giornaliere dei video in tendenza, presentano un **numero di dislikes strettamente maggiore rispetto al numero di likes** ($\text{dislikes} > \text{likes}$).

Poiché un medesimo video può comparire in tendenza per più giorni consecutivi o in diverse regioni geografiche, la soluzione adottata prevede **un singolo job MapReduce** strutturato per filtrare i record direttamente in fase di *Map* (riducendo drasticamente il traffico di rete durante lo *Shuffle & Sort*) ed eseguire la deduplicazione dei titoli in fase di *Reduce*, garantendo l'emissione di ciascun titolo univoco una sola volta.

#### Pipeline di Elaborazione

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

### 2.2 Pseudocodice (Job 1)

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

### 2.3 Risultati Ottenuti (Job 1)

I contatori estratti al termine dell'esecuzione dei job (`Counters`) mostrano la distribuzione dei record analizzati, il numero di occorrenze che soddisfano la condizione $\text{dislikes} > \text{likes}$ e il numero di **titoli univoci** emessi nei file di output (`part-00000`). I risultati sono risultati perfettamente deterministici e identici in tutte e tre le modalità di esecuzione (Locale, Pseudo-Distributed senza YARN e Pseudo-Distributed con YARN).

#### Riepilogo Statistico per Dimensione del Dataset

| Dataset | Regioni Incluse | File | Dim. (MB) | Record Validi Letti | Occorrenze ($\text{Dislikes} > \text{Likes}$) | Record Scartati ($\text{Likes} \ge \text{Dislikes}$) | Titoli Univoci Emessi | Incidenza % su Record Validi |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`input_1`** | US, GB, DE | 3 | 170,72 | 120.705 | **1.690** | 119.015 | **623** | 1,40% |
| **`input_2`** | US, GB, DE, CA, FR, RU | 6 | 353,59 | 243.049 | **4.464** | 238.585 | **2.748** | 1,84% |
| **`input_3`** | Tutte (10 Regioni) | 10 | 514,16 | 375.942 | **6.886** | 369.055 | **4.145** | 1,83% |

#### Estratto dell'Output Grezzo (`part-00000` — Risultati Parziali)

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

### 2.4 Analisi delle Performance (Benchmark Job 1)

Sono stati eseguiti **9 benchmark sperimentali** per il Job 1, combinando le 3 dimensioni crescenti del dataset (`3`, `6` e `10` file CSV) con le 3 modalità di esecuzione Hadoop configurate (`Locale`, `Pseudo_NoYARN`, `Pseudo_ConYARN`). Per la modalità *Locale*, i tempi totali (*wall-clock*) sono stati misurati direttamente a livello di sistema operativo tramite il comando `time` (includendo l'intero ciclo di avvio della JVM e aggiornamento dell'output).

#### Tabella Comparativa dei Tempi di Esecuzione (Real) e Throughput

| Dataset | Regioni | Dim. (MB) | Record Letti | Locale Real (s) | Locale Throughput (MB/s) | Pseudo No YARN Real (s) | Pseudo No YARN Throughput (MB/s) | Pseudo Con YARN Real (s) | Pseudo Con YARN Throughput (MB/s) | Overhead YARN vs No YARN (s) | Rapporto YARN / No YARN |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`input_1`** | US, GB, DE | 170,72 | 120.705 | **12,837** | 13,30 | **23,530** | 7,26 | **42,253** | 4,04 | **+18,723** | **1,80x** |
| **`input_2`** | US, GB, DE, CA, FR, RU | 353,59 | 243.049 | **20,423** | 17,31 | **32,620** | 10,84 | **53,475** | 6,61 | **+20,855** | **1,64x** |
| **`input_3`** | Tutte (10 Regioni) | 514,16 | 375.942 | **27,018** | 19,03 | **34,630** | 14,85 | **82,820** | 6,21 | **+48,190** | **2,39x** |
| **MEDIA** | *Media sui 3 dataset* | **346,16** | **246.565** | **20,093** | **16,55** | **30,260** | **10,98** | **59,516** | **5,62** | **+29,256** | **1,94x** |

#### Rappresentazione Grafica dei Tempi di Esecuzione (Job 1)

![Confronto Tempi Real (s) per Ambiente e Dimensione Input — Job 1](https://github.com/nico-poliba/bigdata-bob/blob/main/report/img/grafico%20job_1_1.jpeg "tempi_exe_isto")

![Andamento Tempi Real (s) al Crescere del Dataset — Job 1](https://github.com/nico-poliba/bigdata-bob/blob/main/report/img/grafico%20job_1.jpeg "tempi_exe_linee")

#### Osservazioni e Commento Critico (Job 1)

1. **Predominio della Modalità Locale e parallelismo multi-core:** L'esecuzione in modalità *Locale* registra le prestazioni migliori su tutti e tre i dataset ($12,837\text{ s}$, $20,423\text{ s}$ e $27,018\text{ s}$), raggiungendo un throughput di picco pari a $19,03\text{ MB/s}$. L'assenza dello strato di rete/RPC di HDFS consente una lettura diretta da filesystem locale, mentre l'utilizzo della CPU compreso tra il $160\%$ e il $193\%$ dimostra lo sfruttamento parallelo di più thread da parte del `LocalJobRunner`.
2. **Scalabilità della modalità Pseudo-Distributed senza YARN (`Pseudo_NoYARN`):** L'esecuzione su HDFS senza YARN si colloca in posizione intermedia ($23,530\text{ s}$, $32,620\text{ s}$ e $34,630\text{ s}$), pagando rispetto alla modalità locale il costo di comunicazione tramite protocollo HDFS e la serializzazione I/O dei blocchi distribuiti. Tuttavia, mostra un'ottima scalabilità: passando da $353,59\text{ MB}$ (`input_2`) a $514,16\text{ MB}$ (`input_3`, $+45,4\%$ di dati), il tempo aumenta di soli $2,01\text{ s}$ ($+6,1\%$), portando il throughput da $10,84\text{ MB/s}$ a $14,85\text{ MB/s}$.
3. **Confronto diretto YARN vs No YARN (`Pseudo_ConYARN` vs `Pseudo_NoYARN`):** L'introduzione di YARN su singola macchina comporta un tempo medio di $59,516\text{ s}$ contro i $30,260\text{ s}$ della modalità senza YARN, introducendo un overhead medio di **$+29,256\text{ s}$** e un fattore di rallentamento medio pari a **$1,94\text{x}$** (con un picco di $2,39\text{x}$ su `input_3`, dove l'allocazione di container separati per i 10 file di input tramite *ResourceManager*, *NodeManager* e *ApplicationMaster* genera una latenza di $+48,190\text{ s}$).

---

## 3. Job 2: Top 5 Canali con il Maggior Numero di Video in Tendenza

**Operatore:** Nicolas Bellomo  
**Ambiente di esecuzione:** Intel Core i5-4300U (2 Core, 4 Thread), 8 GB DDR3, Ubuntu 26.04.1 LTS

### 3.1 Descrizione e Pipeline MapReduce

L'obiettivo del **Job 2** è individuare i **5 canali YouTube** (`channel_title`) che compaiono più frequentemente nelle classifiche giornaliere dei video di tendenza.

A differenza di un approccio basato su due job concatenati, l'implementazione adottata utilizza **un singolo job MapReduce** con un solo task di riduzione (`numReduceTasks = 1`). Questa scelta elimina l'overhead di scrittura e rilettura su HDFS di file intermedi, sfruttando una struttura dati ordinata in memoria (`TreeSet`) all'interno del Reducer per mantenere dinamicamente i primi $N$ elementi (con $N = 5$ configurabile da riga di comando tramite il parametro `yt.top.n`).

#### Pipeline di Elaborazione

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

### 3.2 Pseudocodice (Job 2)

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

### 3.3 Risultati Ottenuti (Job 2)

I risultati estratti dai file di output (`part-00000`) mostrano i primi 5 canali per numero di presenze nelle classifiche giornaliere di tendenza al variare delle regioni incluse nel dataset. I risultati sono risultati identici in tutte e tre le modalità di esecuzione (Locale, Pseudo-Distributed senza YARN e Pseudo-Distributed con YARN).

#### Dataset 1 (`input_1`): US, GB, DE — 170,72 MB (120.705 record validi)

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

#### Dataset 2 (`input_2`): US, GB, DE, CA, FR, RU — 353,59 MB (243.049 record validi)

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

#### Dataset 3 (`input_3`): Tutte le 10 Regioni (US, GB, DE, CA, FR, RU, MX, KR, JP, IN) — 514,16 MB (375.942 record validi)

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

### 3.4 Analisi delle Performance (Benchmark Job 2)

Sono stati eseguiti **9 benchmark sperimentali** per il Job 2, combinando 3 dimensioni crescenti del dataset di input (`input_1`, `input_2`, `input_3`) con le 3 modalità di esecuzione Hadoop configurate (`Local Mode`, `Pseudo-Distributed senza YARN`, `Pseudo-Distributed con YARN`).

#### Tabella Comparativa dei Tempi di Esecuzione (Real) e Throughput

| Dataset | Regioni | Dim. (MB) | Locale Real (s) | Locale Throughput (MB/s) | Pseudo No YARN Real (s) | Pseudo No YARN Throughput (MB/s) | Pseudo Con YARN Real (s) | Pseudo Con YARN Throughput (MB/s) | Overhead YARN vs No YARN (s) | Rapporto YARN / No YARN |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`input_1`** | US, GB, DE | 170,72 | **13,136** | **13,00** | **11,118** | **15,36** | **43,918** | **3,89** | +32,800 | 3,95x |
| **`input_2`** | US, GB, DE, CA, FR, RU | 353,59 | **20,080** | **17,61** | **14,318** | **24,70** | **54,616** | **6,47** | +40,298 | 3,81x |
| **`input_3`** | Tutte (10 Regioni) | 514,16 | **18,772** | **27,39** | **14,706** | **34,96** | **74,674** | **6,89** | +59,968 | 5,08x |

#### Rappresentazione Grafica dei Tempi di Esecuzione (Job 2)

![Confronto Tempi Real (s) per Ambiente e Dimensione Input — Job 2](img/istogramma_job_2.png)

![Andamento Tempi Real (s) al Crescere del Dataset — Job 2](img/grafico_linee_job_2.png)

#### Osservazioni e Commento Critico (Job 2)

1. **Impatto dell'overhead di YARN su singola macchina:** L'esecuzione in modalità *Pseudo-Distributed con YARN* risulta sistematicamente la più lenta (media di $57,736\text{ s}$ contro $13,381\text{ s}$ senza YARN, con un rapporto medio di $4,31\text{x}$ e un overhead medio di $+44,355\text{ s}$). Ciò è dovuto al costo fisso di negoziazione delle risorse con il *ResourceManager*, allocazione dei container tramite *NodeManager* e avvio dell'*ApplicationMaster* su una singola macchina.
2. **Efficienza della modalità Pseudo-Distributed senza YARN:** La configurazione *Pseudo No YARN* (esecuzione diretta tramite *LocalJobRunner* su HDFS) ottiene i tempi migliori su tutti i dataset ($11,118\text{ s}$, $14,318\text{ s}$ e $14,706\text{ s}$), scalando in modo quasi costante all'aumentare dei record da $120\text{k}$ a $375\text{k}$.
3. **Andamento in modalità Locale tra 6 e 10 regioni (`input_2` vs `input_3`):** In modalità *Locale*, l'elaborazione completa su tutte e 10 le regioni (`input_3`, $514,16\text{ MB}$) richiede $18,772\text{ s}$, risultando leggermente più rapida rispetto al dataset a 6 regioni (`input_2`, $353,59\text{ MB}$), che ha impiegato $20,080\text{ s}$ ($-1,308\text{ s}$). Poiché entrambi i tempi restano nello stesso ordine di grandezza ($\approx 19\text{--}20\text{ s}$), questa lieve inversione è attribuibile al riutilizzo della *page cache* del sistema operativo, alle ottimizzazioni JIT della JVM nelle esecuzioni successive e alle normali oscillazioni di scheduling/I/O della macchina durante singole run.
4. **Scalabilità e leggerezza computazionale del Job 2:** Grazie all'automa a stati nel Mapper (che interrompe la scansione della riga CSV subito dopo la colonna 3) e all'uso di un singolo Reducer con `TreeSet` in memoria, il volume di dati trasferiti nella fase di *Shuffle & Sort* è estremamente ridotto (solo coppie `<channel_title, 1>`). Di conseguenza, nelle modalità senza YARN il tempo di elaborazione resta inferiore ai $21\text{ s}$ anche sull'intero dataset da $514,16\text{ MB}$.

---

## 4. Job 3: Categoria con il Maggior Numero Medio di Visualizzazioni

**Operatore:** Giuseppe Oliva  
**Ambiente di esecuzione:** AMD Ryzen 7 5700U (6 Core allocati), 8192 MB RAM, Ubuntu 25.04 (Plucky Puffin, 64-bit) su Oracle VirtualBox

### 4.1 Descrizione e Pipeline MapReduce

L'obiettivo del **Job 3** è individuare la categoria YouTube (`category title`) che registra il **numero medio più alto di visualizzazioni** (*highest average number of views*) all'interno del dataset dei video in tendenza.

Poiché il campo `category_id` nei file CSV può associarsi a categorie differenti a seconda della regione, il progetto prevede l'utilizzo dei file JSON di mappatura (`<REGIONE>_category_id.json`) abbinati a ciascun file CSV. L'implementazione utilizza **un singolo job MapReduce** con un solo task di riduzione (`numReduceTasks = 1`). Questa scelta permette di calcolare la media delle visualizzazioni per ciascuna categoria nella fase `reduce()` e di effettuare il confronto globale per estrarre l'unico vincitore nella fase finale `cleanup()`, evitando la necessità di un secondo job MapReduce concatenato.

#### Architettura dei Moduli

* **Driver (`CategoryAvgDriver`):** configura l'istanza `Job`, imposta le classi di Mapper e Reducer, definisce i tipi intermedi (`Text`, `LongWritable`) e finali (`Text`, `DoubleWritable`) e fissa il numero di reducer a `1`. Inoltre, ispeziona la directory di input e carica automaticamente nella *Distributed Cache* eventuali file `*_category_id.json` presenti.
* **Mapper (`CategoryAvgMapper`):**
  * *Input:* coppie `<LongWritable, Text>` rappresentanti l'offset di riga e l'intera riga del file CSV.
  * *Elaborazione:* nel metodo `setup()` identifica il prefisso regionale (es. `US`, `GB`, `DE`, `RU`) dal nome dello split di input tramite `FileSplit` e carica la mappa `category_id -> title` dal file JSON corrispondente in cache (utilizzando `CategoryID_<id>` come fallback nel caso il JSON non sia disponibile). Nel metodo `map()` scarta l'intestazione (`video_id,...`), effettua il parsing del CSV tramite espressione regolare (`CSV_PATTERN`) per gestire correttamente le virgole interne ai campi tra virgolette, estrae `category_id` (colonna 4) e `views` (colonna 7), e scarta eventuali righe malformate o con valori negativi.
  * *Output:* coppie `<Text, LongWritable>` nella forma `<REGIONE - Categoria, views>`.
* **Reducer (`CategoryAvgReducer`):**
  * *Input:* coppie `<Text, Iterable<LongWritable>>` contenenti la categoria raggruppata e la lista di tutte le visualizzazioni associate.
  * *Elaborazione:* per ogni chiave calcola `sumViews` e `count`, ricavando la media `avgViews = (double) sumViews / count`. Confronta tale media con la variabile di istanza `maxAverageViews`, aggiornando `bestCategory` qualora trovi un valore superiore. Al termine dell'elaborazione di tutte le chiavi, il metodo `cleanup()` emette l'unica coppia vincitrice.
  * *Output:* una singola coppia `<Text, DoubleWritable>` rappresentante la categoria con media più alta e il relativo valore medio.

#### Pipeline di Elaborazione Semplificata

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
- Dataset 1 (US, GB, DE):             GB - CategoryID_28	8160140.516129033
- Dataset 2 (US, GB, DE, CA, FR, RU): RU - CategoryID_22	1.8004205080444026E8
- Dataset 3 (Tutte le 10 Regioni):    RU - CategoryID_22	1.8004205080444026E8
```

### 4.2 Pseudocodice (Job 3)

Di seguito è riportata la logica algoritmica delle tre componenti del job (**Mapper**, **Reducer** e **Driver**).

#### Mapper (`CategoryAvgMapper`)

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

#### Reducer (`CategoryAvgReducer`)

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

#### Driver (`CategoryAvgDriver`)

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

### 4.3 Risultati Ottenuti (Job 3)

I risultati estratti dal file di output (`part-r-00000`) sono rimasti identici al variare delle tre modalità di esecuzione (Locale, Pseudo-Distributed senza YARN e Pseudo-Distributed con YARN), come atteso. Il cambiamento dei risultati è osservabile al variare del dataset: in particolare, i risultati sul dataset intero e su quello a 6 regioni (`US, GB, DE, CA, FR, RU`) coincidono perché entrambi includono la regione con la categoria più vista in assoluto, ovvero la Russia.

#### Dataset 1 (`US_GB_DE`): US, GB, DE

| Dataset | Categoria Vincitrice (`Regione - Categoria`) | Media Visualizzazioni (`DoubleWritable`) | Valore Esteso |
| :--- | :--- | :---: | :---: |
| **`US_GB_DE`** | `GB - CategoryID_28` | `8160140.516129033` | $\approx 8,16$ milioni |

Output grezzo (`part-r-00000`):
```text
GB - CategoryID_28	8160140.516129033
```

#### Dataset 2 (`US_GB_DE_CA_FR_RU`): US, GB, DE, CA, FR, RU

| Dataset | Categoria Vincitrice (`Regione - Categoria`) | Media Visualizzazioni (`DoubleWritable`) | Valore Esteso |
| :--- | :--- | :---: | :---: |
| **`US_GB_DE_CA_FR_RU`** | `RU - CategoryID_22` | `1.8004205080444026E8` | $\approx 180,04$ milioni |

Output grezzo (`part-r-00000`):
```text
RU - CategoryID_22	1.8004205080444026E8
```

#### Dataset 3 (`ALL REGIONS`): Tutte le 10 Regioni (US, GB, DE, CA, FR, RU, MX, KR, JP, IN)

| Dataset | Categoria Vincitrice (`Regione - Categoria`) | Media Visualizzazioni (`DoubleWritable`) | Valore Esteso |
| :--- | :--- | :---: | :---: |
| **`ALL REGIONS`** | `RU - CategoryID_22` | `1.8004205080444026E8` | $\approx 180,04$ milioni |

Output grezzo (`part-r-00000`):
```text
RU - CategoryID_22	1.8004205080444026E8
```

**Analisi dei risultati:**
* **Significato degli ID restituiti:** nei risultati compare il formato di fallback `CategoryID_<id>` (dove `28` corrisponde a *Science & Technology* e `22` a *People & Blogs* nei file JSON di YouTube), indice del fatto che la mappatura da cache JSON non ha risolto il titolo testuale per lo split letto, attivando correttamente il meccanismo di sicurezza previsto nel Mapper.
* **Perché i risultati del secondo e del terzo dataset sono identici:** `US_GB_DE_CA_FR_RU` e `ALL REGIONS` producono esattamente lo stesso risultato (`RU - CategoryID_22` con media `1.8004205080444026E8`, ovvero circa $180$ milioni di visualizzazioni) per tre motivi:
  1. Il secondo dataset è un **sottoinsieme stretto** del terzo dataset e include già i dati della regione **RU**.
  2. Poiché la chiave generata dal Mapper include il prefisso regionale (`RU - CategoryID_22`), l'aggiunta delle quattro nuove regioni (`MX`, `KR`, `JP`, `IN`) nel terzo dataset **non altera** in alcun modo i record e quindi la media calcolata per `RU - CategoryID_22`.
  3. Nessuna delle categorie appartenenti alle quattro regioni aggiunte (`MX`, `KR`, `JP`, `IN`) raggiunge una media di visualizzazioni superiore a $\approx 180,04$ milioni; di conseguenza, il massimo globale rimane invariato.

### 4.4 Analisi delle Performance (Benchmark Job 3)

Sono stati eseguiti **9 test sperimentali** per il Job 3, combinando i 3 dataset a dimensione crescente (`US_GB_DE`, `US_GB_DE_CA_FR_RU`, `ALL REGIONS`) con le 3 configurazioni dell'ambiente Hadoop (**Locale**, **Pseudo-Distributed senza YARN** e **Pseudo-Distributed con YARN**). Per uniformità di confronto, i tempi misurati in minuti e secondi nella modalità YARN sono stati convertiti in secondi.

#### Tabella Comparativa dei Tempi di Esecuzione (Real) e Throughput

| Dataset | Regioni | Dim. (MB) | Locale Real (s) | Locale Throughput (MB/s) | Pseudo No YARN Real (s) | Pseudo No YARN Throughput (MB/s) | Pseudo Con YARN Real (s) | Pseudo Con YARN Throughput (MB/s) | Overhead YARN vs No YARN (s) | Rapporto YARN / No YARN |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`US_GB_DE`** | US, GB, DE | 170,72 | **20,190** | **8,46** | **21,599** | **7,90** | **82,376** *(1m 22,376s)* | **2,07** | +60,777 | 3,81x |
| **`US_GB_DE_CA_FR_RU`** | US, GB, DE, CA, FR, RU | 353,59 | **23,902** | **14,79** | **33,485** | **10,56** | **106,222** *(1m 46,222s)* | **3,33** | +72,737 | 3,17x |
| **`ALL REGIONS`** | Tutte (10 Regioni) | 514,16 | **35,455** | **14,50** | **45,074** | **11,41** | **122,359** *(2m 02,359s)* | **4,20** | +77,285 | 2,71x |

#### Rappresentazione Grafica dei Tempi di Esecuzione (Job 3)

![Confronto Tempi Real (s) per Ambiente e Dimensione Input — Job 3](img/istogramma_job_3.jpeg)

![Andamento Tempi Real (s) al Crescere del Dataset — Job 3](img/grafico_linee_job_3.jpeg)

#### Osservazioni e Commento Critico (Job 3)

1. **Andamento crescente dei tempi nei diversi ambienti:** Dai test emerge chiaramente che i tempi di esecuzione aumentano progressivamente (e dunque le prestazioni in termini di rapidità diminuiscono) passando dalla modalità **Locale** (media $26,516\text{ s}$) alla modalità **Pseudo-Distributed senza YARN** (media $33,386\text{ s}$) fino alla modalità **Pseudo-Distributed con YARN** (media $103,652\text{ s}$). Tale comportamento è pienamente atteso su una singola macchina virtuale.
2. **Rallentamento in modalità Pseudo-Distributed senza YARN:** Rispetto alla modalità locale — in cui tutte le risorse sono dedicate direttamente all'esecuzione del job senza livelli intermedi — in modalità pseudo-distribuita si osserva un leggero ma costante rallentamento ($+1,409\text{ s}$ su 3 regioni, $+9,583\text{ s}$ su 6 regioni, $+9,619\text{ s}$ su 10 regioni). Questo è dovuto al fatto che la singola macchina deve istanziare e gestire **processi JVM separati** per emulare i demoni del sistema distribuito (come `NameNode` e `DataNode` su HDFS) e gestire la lettura/scrittura tramite il filesystem distribuito emulato.
3. **Impatto dell'overhead di YARN:** La configurazione **Pseudo-Distributed con YARN** risulta la più lenta in assoluto (con un overhead medio di $+70,266\text{ s}$ rispetto alla versione senza YARN e tempi fino a $3,81\text{x}$ superiori). Su un singolo nodo, infatti, non si beneficia del parallelismo fisico di un vero cluster, ma si paga interamente l'overhead architetturale di YARN: l'esecuzione dei **nodi di gestione** (`ResourceManager` e `NodeManager`), la negoziazione delle risorse, l'avvio dell'`ApplicationMaster` e la **creazione/distruzione dei container** (con le rispettive JVM `YarnChild`) per ciascun Map e Reduce task.
4. **Scalabilità rispetto alla dimensione del dataset:** All'interno di ciascuna modalità, il tempo cresce in modo regolare all'aumentare delle regioni elaborate. Si nota inoltre che il rapporto `YARN / No YARN` decresce dal $3,81\text{x}$ del dataset più piccolo al $2,71\text{x}$ dell'intero dataset: ciò conferma che l'overhead di YARN ha una forte componente fissa, che tende ad ammortizzarsi man mano che il volume dei dati da elaborare aumenta.

---

## 5. Analisi Comparativa delle Performance (27 Benchmark)

Per offrire una visione d'insieme dell'intera campagna sperimentale, la tabella seguente aggrega tutte le **27 esecuzioni** condotte sui tre job, permettendo un confronto diretto dell'impatto delle modalità di esecuzione e della crescita del volume di input.

### 5.1 Tabella Riepilogativa dei 27 Benchmark

| Job | Dataset | Dim. (MB) | Locale Real (s) | Pseudo No YARN Real (s) | Pseudo Con YARN Real (s) | Overhead YARN vs No YARN (s) | Rapporto YARN / No YARN |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **Job 1** | `input_1` (3 Reg.) | 170,72 | 12,837 | 23,530 | 42,253 | +18,723 | 1,80x |
| **Job 1** | `input_2` (6 Reg.) | 353,59 | 20,423 | 32,620 | 53,475 | +20,855 | 1,64x |
| **Job 1** | `input_3` (10 Reg.) | 514,16 | 27,018 | 34,630 | 82,820 | +48,190 | 2,39x |
| **Job 2** | `input_1` (3 Reg.) | 170,72 | 13,136 | 11,118 | 43,918 | +32,800 | 3,95x |
| **Job 2** | `input_2` (6 Reg.) | 353,59 | 20,080 | 14,318 | 54,616 | +40,298 | 3,81x |
| **Job 2** | `input_3` (10 Reg.) | 514,16 | 18,772 | 14,706 | 74,674 | +59,968 | 5,08x |
| **Job 3** | `input_1` (3 Reg.) | 170,72 | 20,190 | 21,599 | 82,376 | +60,777 | 3,81x |
| **Job 3** | `input_2` (6 Reg.) | 353,59 | 23,902 | 33,485 | 106,222 | +72,737 | 3,17x |
| **Job 3** | `input_3` (10 Reg.) | 514,16 | 35,455 | 45,074 | 122,359 | +77,285 | 2,71x |

### 5.2 Discussione Critica Trasversale

1. **Dominanza dell'overhead di YARN su singolo nodo:** In tutti e tre i job — indipendentemente dall'hardware o dalla presenza di virtualizzazione — la modalità *Pseudo-Distributed con YARN* è nettamente la più onerosa in termini temporali (con rapporti `YARN / No YARN` compresi tra $1,64\text{x}$ e $5,08\text{x}$). Questo dimostra sperimentalmente che YARN è progettato per scalare orizzontalmente su cluster multi-nodo: su una singola macchina, il costo di orchestrazione (*ResourceManager*, *NodeManager*, *ApplicationMaster*, container `YarnChild`) domina il tempo totale di elaborazione su dataset nell'ordine delle centinaia di MB.
2. **Differenze di costo computazionale tra i tre job:**
   * **Job 2** risulta il più leggero in assoluto ($14,706\text{ s}$ su $514,16\text{ MB}$ in *Pseudo No YARN*): l'automa a stati interrompe la scansione già dopo la colonna 3 (`channel_title`) e il Reducer mantiene solo un `TreeSet` di dimensione $N=5$.
   * **Job 1** presenta tempi leggermente superiori in fase di parsing poiché deve scansionare fino alla colonna 9 (`dislikes`), ma beneficia di un filtro molto selettivo nel Mapper ($< 2\%$ dei record emessi verso lo *Shuffle & Sort*).
   * **Job 3** registra i tempi più elevati (anche in virtù dell'esecuzione all'interno di Oracle VirtualBox), poiché adotta il parsing tramite espressioni regolari (`Pattern.compile`) sull'intera riga CSV e gestisce il caricamento dei file JSON tramite *Distributed Cache* insieme al calcolo aggregato di somme e medie su tutte le categorie.
3. **Confronto tra *Locale* e *Pseudo No YARN*:** In assenza di YARN, le due modalità restano sullo stesso ordine di grandezza. Nei Job 1 e 3 la modalità *Locale* risulta più rapida grazie all'accesso diretto al filesystem senza layer HDFS, mentre nel Job 2 la leggerezza del parsing e le condizioni di *page cache* / I/O dell'host nativo hanno favorito leggermente *Pseudo No YARN*.

---

## 6. Appendice: Codice Sorgente

Tutti i sorgenti sono inoltre disponibili e versionati nel repository GitHub del gruppo: [https://github.com/nico-poliba/bigdata-bob](https://github.com/nico-poliba/bigdata-bob).

### 6.1 Sorgenti Job 1

#### `Driver_job1.java`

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

#### `Mapper_job1.java`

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

#### `Reducer_job1.java`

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

### 6.2 Sorgenti Job 2

#### `YT_job2_Driver.java`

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

#### `YT_job2_Mapper.java`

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

#### `YT_job2_Reducer.java`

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

### 6.3 Sorgenti Job 3

#### `CategoryAvgDriver.java`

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

        job.setNumReduceTasks(1);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(LongWritable.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(DoubleWritable.class);

        Path inputPath = new Path(args[0]);
        Path outputPath = new Path(args[1]);

        FileInputFormat.addInputPath(job, inputPath);
        FileOutputFormat.setOutputPath(job, outputPath);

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

#### `CategoryAvgMapper.java`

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

    private static final Pattern CSV_PATTERN = Pattern.compile("\"([^\"]*)\"|([^,]+)");

    @Override
    protected void setup(Context context) throws IOException, InterruptedException {
        FileSplit fileSplit = (FileSplit) context.getInputSplit();
        Path filePath = fileSplit.getPath();
        String fileName = filePath.getName();

        if (fileName.length() >= 2) {
            regionPrefix = fileName.substring(0, 2).toUpperCase();
        }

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

            Pattern itemPattern = Pattern.compile("\"id\"\\s*:\\s*\"([^\"]+)\".*?\"title\"\\s*:\\s*\"([^\"]+)\"", Pattern.DOTALL);
            Matcher matcher = itemPattern.matcher(content);
            while (matcher.find()) {
                String id = matcher.group(1).trim();
                String title = matcher.group(2).trim();
                categoryMap.put(id, title);
            }
        } catch (IOException e) {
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

        if (key.get() == 0 && line.startsWith("video_id,")) {
            return;
        }

        String[] fields = parseCsvLine(line);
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
        }
    }
}
```

#### `CategoryAvgReducer.java`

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
        if (bestCategory != null) {
            context.write(new Text(bestCategory), new DoubleWritable(maxAverageViews));
        }
    }
}
```