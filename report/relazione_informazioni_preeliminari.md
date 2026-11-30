## Informazioni preeliminari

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

* **Dataset 1 (3 Regioni):** record relativi a `US, GB, DE`;
* **Dataset 2 (6 Regioni):** record relativi a `US, GB, DE, CA, FR, RU`;
* **Dataset 3 (10 Regioni):** l'intero dataset completo (`US, GB, DE, CA, FR, RU, MX, KR, JP, IN`).

Durante la fase di lettura nei Mapper non è stato necessario modificare fisicamente i file sorgente, ma sono state introdotte operazioni di pulizia e validazione direttamente in fase di *parsing*: in particolare, la rimozione delle righe di intestazione (`video_id,...`), la gestione corretta dei campi racchiusi tra virgolette contenenti virgole interne e lo scarto di eventuali righe corrotte o spezzate su più linee (dovute a caratteri di nuova riga presenti nelle descrizioni dei video).
````[cite: 7, 11, 12]
