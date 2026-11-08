# Istruzioni per gli agenti

Questo è un progetto didattico: il codice deve essere comprensibile e aiutare a capire le scelte implementative.

## Documenti di riferimento

- Leggi [README.md](README.md) per una sintesi del sistema attuale e l'accesso alla documentazione.
- Prima di modificare il codice, consulta [dev/stato.md](dev/stato.md), [dev/progetto.md](dev/progetto.md) e [dev/sviluppo.md](dev/sviluppo.md): contengono avanzamento e prossimo passo, obiettivi e roadmap, comandi e regole operative. Rispetta il percorso didattico e l'ambito del passo corrente.
- Usa la [guida in docs/](docs/README.md) per le spiegazioni di architettura, funzioni implementate, messaggistica ed esperimenti sul sistema attuale.

## Manutenzione della documentazione

- Mantieni il README della radice breve, centrato sullo stato corrente; obiettivi dettagliati, scenario futuro e roadmap appartengono a `dev/progetto.md`.
- Aggiorna `dev/stato.md` quando cambiano avanzamento, prossimo lavoro, decisioni aperte o risultati dei collaudi. Riporta date ed esiti effettivi, distinguendo i risultati precedenti dalle verifiche appena eseguite.
- Mantieni comandi, configurazione e procedure di verifica in `dev/sviluppo.md`; aggiorna le pagine pertinenti di `docs/` quando cambiano comportamento o concetti spiegati dalla guida.
- Usa collegamenti relativi verso il documento di riferimento per i dettagli condivisi. Mantieni aggiornata la sintesi del README senza duplicare intere procedure o roadmap.
- Versiona sia `dev/` sia `docs/`. Preferisci aggiornare le pagine esistenti a creare recap datati che ne duplicano il contenuto.

## Commenti e documentazione

- Segui le convenzioni pydocstyle/PEP 257: nelle docstring articolate usa un sommario sulla prima riga, una riga vuota e un breve corpo che spieghi comportamento e scelte rilevanti.
- Documenta funzioni e metodi con sezioni in stile Google `Args`, `Returns`, `Yields` e `Raises` quando servono. Descrivi il significato di input e risultati senza ripetere solo nomi e tipi della firma; indica effetti collaterali, vincoli ed eccezioni utili all'uso.
- Installa gli strumenti di sviluppo con `uv sync --locked` ed esegui i controlli tramite `uv run --locked`, usando le versioni dell'ambiente del progetto.
- Verifica le docstring modificate con `uv run --locked pydocstyle --convention=google <file>`.
- Usa commenti nel corpo del codice solo per passaggi non immediati, motivazioni delle scelte o concetti didattici utili.
- Indica effetti collaterali, vincoli ed eccezioni rilevanti quando servono a comprendere l'utilizzo.
- Evita commenti ovvi, ripetitivi o su ogni riga. Per funzioni semplici può bastare una breve docstring.
- Mantieni la documentazione concisa e aggiornata quando modifichi il codice.

## Richieste di permesso

- Quando chiedi il permesso per eseguire un'azione tramite comando, mostra il comando completo in un blocco di codice prima della richiesta, spiegando brevemente cosa farà e perché serve il permesso.
- Includi gli argomenti e, quando rilevante, la directory di esecuzione. Oscura eventuali credenziali, token o altri dati sensibili, indicando chiaramente le parti omesse.
