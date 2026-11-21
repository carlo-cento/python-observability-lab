# Guida al laboratorio

Queste pagine spiegano il sistema realizzato, le scelte implementative e le prove utili per comprenderlo. Seguono il codice attuale; i componenti futuri sono descritti nel [piano di sviluppo](../dev/progetto.md).

## Percorso di lettura

1. [Architettura](architettura.md): servizi, ciclo di vita e mappa delle funzioni implementate.
2. [Messaggistica](messaggistica.md): dalla richiesta HTTP all'ack, con contratti, identificativi e gestione degli errori.
3. [Esperimenti](esperimenti.md): leggere le trace batch, confrontare prefetch e concorrenza, interrompere la propagazione e osservare attesa, persistenza, riconnessione ed errori HTTP.

Per chiarire un termine o ripassare, consultare il [glossario](glossario.md): raccoglie le definizioni per argomento e distingue il sistema attuale dai concetti previsti nei passi successivi.

Per ripartire velocemente, leggere prima il [README del repository](../README.md). Per installare l'ambiente, configurare i servizi o eseguire i controlli, usare [sviluppo locale](../dev/sviluppo.md). Avanzamento e risultati dei collaudi sono in [stato dello sviluppo](../dev/stato.md).

La guida e i documenti in `dev/` sono Markdown versionati insieme al codice. Le spiegazioni vengono aggiornate nelle rispettive pagine e i nuovi termini aggiunti al glossario, così l'indice rimane il punto di accesso stabile anche dopo nuove sessioni di lavoro.
