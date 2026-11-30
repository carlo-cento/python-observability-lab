# Guida al laboratorio

Queste pagine spiegano il sistema realizzato, le scelte implementative e le prove utili per comprenderlo. Il [piano di sviluppo](../dev/progetto.md) descrive gli obiettivi e il percorso seguito.

## Percorso di lettura

1. [Architettura](architettura.md): servizi, ciclo di vita e mappa delle funzioni implementate.
2. [Messaggistica](messaggistica.md): dalla richiesta HTTP all'ack, con contratti, identificativi e gestione degli errori.
3. [Esperimenti](esperimenti.md) — Leggere le trace batch, confrontare prefetch e concorrenza, osservare la cache, seguire retry, riconsegna e DLQ e aprire una trace da un log in Grafana.

Il [glossario](glossario.md) raccoglie le definizioni per argomento e rimanda alle sezioni della guida che le approfondiscono.

Per ripartire velocemente, leggere prima il [README del repository](../README.md). Per installare l'ambiente, configurare i servizi o eseguire i controlli, usare [sviluppo locale](../dev/sviluppo.md). Avanzamento e risultati dei collaudi sono in [stato dello sviluppo](../dev/stato.md).

La guida e i documenti in `dev/` sono Markdown versionati insieme al codice. Le spiegazioni vengono aggiornate nelle rispettive pagine e i nuovi termini aggiunti al glossario, così l'indice rimane il punto di accesso stabile anche dopo nuove sessioni di lavoro.
