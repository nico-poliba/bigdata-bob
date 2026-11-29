# Relazione Finale — Primo Progetto di Big Data Analytics

**Corso:** Big Data Analytics (A.A. 2026/2027) — Politecnico di Bari  
**Dataset di riferimento:** YouTube Trending Videos (`https://www.kaggle.com/datasets/datasnaek/youtube-new`)  
**Scadenza:** 30 Novembre 2026

---

## Struttura Suggerita della Relazione (Report Unico)

L'idea è di produrre un **unico documento finale** (es. in PDF, accompagnato dai sorgenti Java) per evitare ripetizioni su dataset, ambiente Hadoop e configurazioni di benchmark, facilitando il confronto tra i tre job e i **27 benchmark complessivi** (3 job $\times$ 3 dataset $\times$ 3 modalità di esecuzione).

### 1. Introduzione, Dataset e Ambiente Sperimentale
- **Obiettivi del progetto:** panoramica sui tre job MapReduce richiesti (video con più dislike che like, Top 5 canali per numero di video in tendenza, categoria con media visualizzazioni più alta tramite join con JSON).
- **Dataset YouTube:** descrizione dei file CSV regionali e dei relativi file JSON per le mappature di `category_id` su 10 regioni (`US`, `GB`, `DE`, `CA`, `FR`, `RU`, `MX`, `KR`, `JP`, `IN`), oltre alla definizione dei tre sottoinsiemi di input:
  - `input_1` (3 regioni: `US`, `GB`, `DE`)
  - `input_2` (6 regioni: `US`, `GB`, `DE`, `CA`, `FR`, `RU`)
  - `input_3` (10 regioni: tutte le regioni disponibili)
- **Ambienti di esecuzione:** descrizione delle tre configurazioni testate su Hadoop (es. *Local Mode*, *Pseudo-Distributed senza YARN*, *Pseudo-Distributed con YARN*) e metodologia di misurazione dei tempi.

### 2. Job 1 — Video con Dislikes Maggiori dei Likes
- **Descrizione e Pipeline MapReduce:** schema delle fasi (Map, eventuale Combiner/Reduce) e gestione del parsing CSV.
- **Pseudocodice:** logica algoritmica sintetica (senza dettagli boilerplate di Java/Hadoop).
- **Risultati ottenuti:** output estratti sui tre dataset (in base al perimetro previsto per il Job 1).
- *(Nota: i tempi di esecuzione del Job 1 confluiscono anche nella sezione comparativa dei benchmark).*

### 3. Job 2 — Top 5 Canali per Numero di Video in Tendenza
- **Descrizione e Pipeline MapReduce:** architettura a singolo job con `numReduceTasks = 1`, parsing CSV selettivo con controllo del formato data e mantenimento dei Top $N$ in memoria tramite struttura ordinata (`TreeSet`).
- **Pseudocodice:** logica di `MAP`, `REDUCE` e fase finale di emissione (`CLOSE`).
- **Risultati ottenuti:** classifica dei primi 5 canali per `input_1`, `input_2` e `input_3` con relativi conteggi.
- *(Riferimento ai dati in `job2_relazione.md`).*

### 4. Job 3 — Categoria con Media di Visualizzazioni più Alta
- **Descrizione e Pipeline MapReduce:** modalità di integrazione tra i record CSV (`category_id`, `views`) e i file JSON regionali per risolvere il nome della categoria, calcolo delle medie/aggregazioni.
- **Pseudocodice:** logica di `MAP` e `REDUCE` (ed eventuale `SETUP`/lettura JSON).
- **Risultati ottenuti:** categoria vincente (e/o classifica/riepilogo) sui tre dataset.

### 5. Analisi Comparativa delle Performance (27 Benchmark)
- **Tabella riepilogativa dei tempi:** confronto tra *Local*, *Pseudo No YARN* e *Pseudo Con YARN* al variare di `input_1`, `input_2` e `input_3` per ciascun job.
- **Grafici comparativi:** grafici a barre / andamenti al crescere della dimensione dell'input nei tre ambienti.
- **Discussione critica:** impatto dell'overhead di YARN in ambiente pseudo-distribuito su singola macchina, scalabilità al crescere del volume di dati e differenze di costo computazionale tra i tre job.

### 6. Appendice — Codice Sorgente
- Organizzazione dei package e classi Java per Job 1, Job 2 e Job 3 (oppure riferimento strutturato ai file inclusi nell'archivio di consegna).

---

## Checklist Operativa per il Gruppo
- [X] Allineare i nomi dei file `.md` / sezioni di ciascun membro del team su `main` (o tramite branch/PR).
- [X] Verificare che tutti i 27 tempi di esecuzione siano coerenti nelle unità di misura e nelle etichette dei dataset.
- [X] Controllare che pseudocodice, tabelle e grafici siano leggibili nell'esportazione PDF finale.
- [X] Allegare/verificare tutti i sorgenti `.java` prima della consegna del 30 novembre.
