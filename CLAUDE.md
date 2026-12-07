# CLAUDE.md – familieapp-backend

Instruksjoner og kontekst for Claude Code i dette repoet. Frontend ligger i søsterrepoet
`familieapp` (se `CLAUDE.md` der for prosjektoversikt, enheter og arbeidsflyt).

> `README.md` her er **utdatert**. Den beskriver bare den første Spond-versjonen.
> Stol på koden og denne filen.

## Om prosjektet

Backend for **Brief**, en privat familieassistent for én familie (Gustav, Rasmus, Kristin og
Truls). Den henter meldinger fra flere kilder, lar Claude klassifisere og oppsummere dem, og
serverer meldingsfeed, AI-chat og en strukturert ukesoversikt til frontend. Eieren har ikke
kodebakgrunn.

## Stack og drift

- **Python / FastAPI**, `uvicorn main:app` (`Procfile`, `railway.toml`). Hostes på **Railway**:
  `https://familieapp-backend.up.railway.app`, med helsesjekk på `/`.
- **PostgreSQL** (Railway) via `asyncpg`. Tabellene opprettes automatisk ved oppstart
  (`init_db`, `init_user_tables`, `init_ai_tables`, `init_push_tables`). Det finnes ingen
  migreringsverktøy. Nye kolonner legges til med `ALTER TABLE … ADD COLUMN IF NOT EXISTS` i
  init-funksjonene.
- Ingen tester og ingen CI.
- **Deploy bare ved kodeendringer:** `watchPatterns` i `railway.toml` gjør at Railway bare
  deployer når `*.py`, `requirements.txt`, `Procfile`, `railway.toml` eller lignende oppsett
  endres. Endringer som bare gjelder `CLAUDE.md`/`README.md`, kan derfor merges med en gang uten
  deploy. Hver deploy tømmer ukeoversikt-cachen og koster en runde med tokens. Legges det til nye
  filer som påvirker kjøringen, for eksempel datafiler eller ny konfig, må de inn i
  `watchPatterns`.

## Filer

| Fil | Hva |
|---|---|
| `main.py` | FastAPI-appen: alle endepunkter, bakgrunnsløkker (`sync_loop`, `evening_summary_loop`), synk per bruker, AI-chat, ukesoversikt, proxyer for WhatsApp og varme |
| `database.py` | Tabellene `messages`, `user_profile`, `api_usage` og `push_subscriptions`, og spørringer |
| `users.py` | Tabellene `users` og `user_settings` (kildeoppsett, familiekontekst, API-nøkkel per bruker) |
| `auth.py` | bcrypt, JWT (`JWT_SECRET`), kryptering av lagrede hemmeligheter (`ENCRYPTION_KEY`) |
| `ai_service.py` | Klassifisering og scoring av meldinger med Claude |
| `spond_service.py` | Spond-integrasjon |
| `showbie_service.py` | Showbie (reverse-engineered API + Claude Vision for ukeplaner) |
| `email_service.py` | Skoleplattform via IMAP + PDF-uttrekk |
| `caldav_service.py` | iCloud-kalender via CalDAV |
| `family_profile.py` | Kobler Spond- og kalendergrupper til riktig barn ut fra familieprofilen (lagnavn i anførselstegn under `**Navn**:`). Gjetter aldri, og ingen lagnavn er hardkodet |
| `weather_service.py` | Værvarsel fra MET Norway. Dagens vær lagres løpende og «fryses» når dagen er over |
| `push_service.py` | Web push (VAPID) |

### Hvem en kalenderhendelse gjelder (`_tag_calendar_events_with_spond`)

Settes i kode, aldri av AI-en. Rekkefølge:
1. **Navn i tittelen vinner alltid.** Nevner tittelen ett eller flere navn/kallenavn fra
   familieprofilen («K og T trening», «R & G gymtøy», «Bandytrening G17»), brukes **alle** de
   navngitte («Gjelder: Kristin og Truls»), og tidsmatchingen mot Spond hoppes over. Før 21.11.2026
   ble titler med flere navn sendt videre til tidsmatchingen, og «K og T trening» ble tagget
   «Rasmus» fordi han hadde en Spond-trening på samme tid.
2. Ellers tidsmatching mot taggede Spond-arrangementer (25 min, 35 min med idrettsord, startdato
   for heldags/flerdagers).
3. Ingen treff gir ingen tag, og prompten plasserer da hendelsen hos Kristin og Truls.

## Sikkerhet (repoene kan være offentlige)

Koden kan deles offentlig (eierens valg 21.11.2026). Alle hemmeligheter ligger derfor **bare** i
Railway, og koden har ingen reserveverdier som gir tilgang:
- **`JWT_SECRET`** har ingen standardverdi. Mangler den, avvises all innlogging.
- **Registrering er stengt.** En ny bruker krever `REGISTRATION_CODE` i Railway, og koden må
  oppgis (`registration_code`). Unntaket er den aller første brukeren i en tom database, så en som
  kopierer koden kan komme i gang. Frontend har foreløpig ikke et felt for koden. Det må legges inn
  den dagen det blir aktuelt med flere brukere.
- **Varmestyring (`/heating/*`)** er bare for e-postene i `HEATING_ALLOWED_EMAILS`, eller hvis den
  ikke er satt, bare for den første brukeren (eieren). Kristin bruker eierens innlogging.
- **WhatsApp-inngangene** (`/messages/ingest`, `/integrations/whatsapp/status`) avviser alt hvis
  `API_TOKEN` mangler. WhatsApp-tjenesten sender verdien i headeren `x-api-token`.
- Legg aldri inn nøkler, passord eller tokens i koden eller i `CLAUDE.md`.

## Viktige endepunkter

Alle unntatt `/`, `/auth/*` og `/push/vapid-key` krever `Authorization: Bearer <JWT>`.

- **Auth:** `/auth/register`, `/auth/login`, `/auth/me`, `/auth/change-password`,
  `/auth/forgot-password` (Resend).
- **Meldinger:** `GET /messages`, `PATCH /messages/{id}`, `POST /sync`, `POST /fetch-history`,
  `POST /messages/ingest` (fra WhatsApp-tjenesten, med headeren `x-api-token` = `API_TOKEN`).
- **AI:** `POST /ai/chat`, `GET /ai/week-overview?week_offset=0|1&refresh=` (ukeplanen),
  `POST /ai/learn`, `GET/POST /ai/history`.
- **Ukeplan-støtte:** `GET /weather/week`, `GET/PUT /heating/level`, `GET /heating/devices`,
  `GET /heating/timers`.
- **Innstillinger og annet:** `/settings`, `/profile`, `/stats/api`, `/push/*`, `/whatsapp/*`,
  `/showbie/test`, `/caldav/calendars`, `/admin/*` (engangsoppryddinger).

### `/ai/week-overview`
Bygger en prompt av meldinger fra de siste 14 dagene, kalenderen, familiekonteksten
(`family_context`) og lært kontekst (`ai_learned_context`). Claude svarer med strukturert JSON:
`days[].people[Navn] = {skole:[…], annet:[…]}`. Frontend (`uke.js`) er avhengig av dette
formatet. Endres det, må frontend endres samtidig.

- **Cache:** `_week_cache` ligger i minnet, med nøkkel `bruker:mandag`. Den hoppes bare over med
  `refresh=true` og nullstilles ved redeploy. Vanlig bytte mellom uker er gratis. Bare
  «Oppdater» og auto-oppdateringen i frontend koster tokens.
- **Rekkefølge innenfor meldingsbudsjettet:** ekte ukeplaner først, så øvrig skole-innhold, så
  resten. Ukeplaner gjenkjennes med heuristikken **«minst tre ukedagsnavn i teksten»**.
  Budsjettoverskridelse gir `continue`, ikke `break`.
- **`skole_funnet`:** AI-en skriver først en ren opptelling av hva ukeplanen inneholder, og
  fordeler den deretter på dagene. Feltet ignoreres av appen, men logges. Avviker opptellingen
  fra `days`, ligger feilen i fordelingen og ikke i lesingen. Det var denne strukturelle grepet
  som løste dekningsproblemet, ikke formuleringene i prompten.
- **Tilleggslinjer (fra 20.11.2026):** Praktisk tilleggsinfo om en aktivitet (kjøring/henting,
  oppmøte, noe som må huskes eller tas med) flettes **ikke** inn i aktiviteten. Den blir en egen
  linje uten klokkeslett, med et emoji modellen velger selv (🚗, 🛂/🎒, 📍 …), rett etter
  aktiviteten i lista. Hver tilleggslinje merkes med `+` først (`+🚗 Kjører m/N`). Frontend fjerner
  merket, plasserer linjen under aktiviteten og viser den i lekse-skrift. Tilleggslinjer utelates aldri for å spare plass og teller ikke mot grensen på
  3 per celle. Avlysning eller ny tid endrer aktivitetens eget stikkord. Selvstendige stikkord uten
  tid står først i lista. Frontend (`buildDayRows()` i `uke.js`) bruker rekkefølgen til å legge
  tilleggslinjene i samme rad som aktiviteten. Endres rekkefølgeregelen, må frontend sjekkes.
- **Linjelengde:** ca. **50 tegn** (økt fra 40 den 20.11.2026).
- **Thinking/effort:** står på `output_config.effort = "low"`, og det **må** være satt et
  eksplisitt tak. Uten effort-innstilling brukte modellen hele `max_tokens` på tenking og
  returnerte et tomt svar.

### Ukeoversikt-prompten er i en skjør balanse: prøvd og forkastet

Ikke gjenta disse uten en god grunn:

| Forsøk | Resultat |
|---|---|
| `effort: "medium"` | 200 OK, men helt tomt skoleinnhold. Testen var **ugyldig** (se «tapt linje» under), så dette er egentlig uavklart |
| Ingen effort-innstilling | Hele `max_tokens` gikk til tenking, og svaret ble tomt |
| Sterkere og mer insisterende prompt-tekst | Svaret svingte: vektla jeg lekser, forsvant timeplan-aktivitetene, og omvendt |
| Nøkkelordsøk («ukeplan», «lekser») for å finne ukeplaner | Feiler fordi Claude Vision sine bildebeskrivelser nevner disse ordene meta-tekstlig. Bruk tre-ukedager-heuristikken |
| `break` ved budsjettoverskridelse | Én for stor melding stoppet alt bak den |
| Sortering kun etter nyhet | Ukeplanen tapte budsjettet mot ferskere støy (bilder, oppskrifter) |
| «Flett inn» praktisk info i aktivitetens linje (+ maks 40 tegn + maks 3 stikkord) | Reglene kolliderte: «husk pass» (nyeste WhatsApp-melding) ble droppet for å få plass til en eldre opplysning i samme linje. Erstattet av tilleggslinjer |

## Claude API

- Kalles direkte med `httpx` mot `https://api.anthropic.com/v1/messages`, ikke via SDK.
- API-nøkkelen hentes **per bruker** fra `user_settings.claude_api_key` (`_get_api_key`), med
  `ANTHROPIC_API_KEY` som reserve.
- Modeller i bruk: `claude-sonnet-5` (chat, ukesoversikt, klassifisering, Showbie Vision,
  kveldsoppsummering) og `claude-haiku-4-5-20251001` (`/ai/learn`). Pensjonerte modeller gir 404.
  Oppdater alle steder samtidig (`grep -n "claude-" *.py`).
- Forbruket logges i tabellen `api_usage` (`/stats/api`).

## Bakgrunnsjobber

- `sync_loop`: synker alle aktive brukere hvert 30. minutt på dagen og hvert 90. minutt om natten
  (23–06, Oslo-tid), og oppdaterer været. Nye meldinger → AI-behandling → push-varsel.
- `evening_summary_loop`: kveldsoppsummering av morgendagen som push, på tidspunktet brukeren
  har valgt (`evening_summary_time`, standard 20:00).

## Miljøvariabler (Railway)

Bare navnene står her, aldri verdiene. Verdiene ligger i Railway, ikke i repoet.

`DATABASE_URL`, `JWT_SECRET`, `ENCRYPTION_KEY`, `API_TOKEN`, `ANTHROPIC_API_KEY`,
`RESEND_API_KEY`, `VAPID_PUBLIC_KEY`, `VAPID_PRIVATE_KEY`, `VAPID_EMAIL`, `WHATSAPP_SERVICE_URL`,
`HEATING_API_URL`, `HEATING_API_TOKEN`, `WEATHER_LAT`, `WEATHER_LON`, `WEATHER_USER_AGENT`
(valgfri), `REGISTRATION_CODE` (valgfri, stengt uten), `HEATING_ALLOWED_EMAILS` (valgfri), og e-postoppsett som `EMAIL_HOST`/`EMAIL_*` eller nummerert `EMAIL_1_*`…`EMAIL_9_*`.

## Eksterne tjenester utenfor dette repoet

- **WhatsApp-tjenesten** (Node.js/Baileys, egen Railway-tjeneste, privat repo
  `t-rulez/whatsapp-service`, som kan legges til i økten ved behov). Den er egen fordi den må holde en
  åpen WhatsApp Web-tilkobling 24/7, bare finnes for Node.js, og ikke skal brytes av backend-deploys.
  Den sender meldinger til `/messages/ingest` og varsler frakobling til
  `/integrations/whatsapp/status`.
  Driftsnotater (feilsøkt 07.12.2026):
  - **QR-kode for ny innlogging:** i Brief under Innstillinger → WhatsApp, eller `/qr` på tjenestens
    egen adresse (står i Railway → tjenesten → Settings → Networking). **Skriv aldri tjenestens
    adresse i dette repoet**, som er offentlig. Endepunktene er åpne (se «Gjenstår»). NB: adressen
    står allerede som standardverdi i det offentlige frontend-repoet (`app.js`, `index.html`).
  - **Innloggingsmappen `/app/.wwebjs_auth` er et Railway-volum.** Den skal aldri slettes, bare
    tømmes (`clearAuthState()`). `fs.rmSync` på selve mappen gir `EBUSY`. Før PR #1 i
    `whatsapp-service` ga det en krasj-løkke uten QR-kode («Application failed to respond»).
  - **Versjonen huskes** i `baileys-version.json` i volumet (`getWaVersion()`). Når versjonsoppslaget
    feilet, falt Baileys tilbake til en gammel innebygd versjon. WhatsApp svarte `405` i løkke, og til
    slutt ble enheten logget ut (`401`). Gjenkobling skjer nå med økende ventetid (5 s → maks 5 min).
  - **Statuskoder i loggen:**
    - `428`: forbindelsen ble lukket. Normalt, kobler til selv.
    - `405`: avvist, ofte for gammel versjon.
    - `401`: logget ut av WhatsApp, krever ny QR.
    - `440`: en annen tilkobling tok over.
- **HomeControl** (repo `t-rulez/home-control`): eierens egen, separate løsning for
  varmestyring (Mill, MELCloud, Adax). Den er ikke del av Brief, og Brief når den bare via proxyen
  `/heating/*`. Endringer i ovnslogikken gjøres i HomeControl, og repoet kan legges til i økten
  ved behov. Proxyen legger på `X-API-Token` på serversiden. Tokenet ligger **bare** som
  `HEATING_API_TOKEN` i Railway og skal aldri deles i chat. Blir det delt, skal det byttes. Adax
  tåler én skriving per 30 sekunder og kan bruke 1–10 minutter på å endre seg fysisk.

## Vær (`weather_service.py`)

- **Bevisst holdt utenfor AI-en.** `/weather/week` er rent HTTP + database og bruker null
  tokens, slik at det ikke kan forstyrre ukeoversikt-prompten.
- Det som lagres er **siste varsel laget mens dagen pågikk**, ikke en observasjon av hva været
  faktisk ble. Bare inneværende og neste uke beholdes. Rader eldre enn mandag i inneværende uke
  slettes.
- Værhistorikk finnes bare fra 20.11.2026. Tidligere dager kan ikke hentes fra locationforecast.
  Historisk vær ville krevd MET sitt Frost-API, som har egen innlogging.
- **MET-vilkårene er bindende:** identifiserende User-Agent (ellers blokkeres trafikken),
  respekter `Expires` og `If-Modified-Since`, kreditering etter CC BY 4.0, og maks fire desimaler
  i lat/lon.
  Unntak: kreditering vises **ikke** i appen. Det er eierens bevisste valg med akseptert risiko.

## Showbie

- Hver ny fil sendes gjennom Claude Vision (opptil 10 forhåndsvisningssider). Det skjer bare én
  gang per fil (`existing_ids`), så i stabil drift er kostnaden null. Forbruket logges i
  `api_usage` med purpose `"vision"`. Se statistikksiden før noe optimaliseres.
- Showbie-tokenet utløper etter ca. seks måneder og må fornyes manuelt.
- `ai_auto_skip` markerer ukeplaner som lavt prioritert («utenfor interesseområde»). Det påvirker
  feeden, men ikke ukeoversikten, som ignorerer status.

## Kjente fallgruver

- **Railway fletter logglinjer** fra samtidige forespørsler, så flerlinjers loggblokker blir
  stokket om. Bruk enlinjers logging, og ikke stol på strukturen i en flerlinjers blokk. Dette har
  før ført til en feil konklusjon (at en fil manglet).
- **200 OK betyr ikke at datastien virker.** Under en refaktorering forsvant
  `msg_context += …`. AI-en fikk tom kontekst og svarte 200 OK med tomt innhold, uten feilmelding.
  Sjekk at dataene faktisk kommer fram.
- **Sluttdato i iCal er eksklusiv.** En heldagshendelse fredag–søndag har `DTEND` = mandag 00:00,
  og en hendelse 20:00–00:00 slutter «neste dag» kl. 00:00. `format_events_for_ai()` regner derfor
  siste dag som dagen før en slutt kl. 00:00, og merker heldagshendelser «(heldag)». Før 22.11.2026
  ble Birger Cup vist også på mandag. `_tag_calendar_events_with_spond()` bruker fortsatt de rå
  tidspunktene (heldags-deteksjonen trenger varigheten).
- **Ukeoversikten varierer fra gang til gang** (`effort: "low"`, og temperaturen kan ikke senkes
  når tenking er på). Korte praktiske kommentarer i WhatsApp, som «husk pass», kan komme med i én
  runde og mangle i den neste (observert 20.11.2026: med i 2 av 3 runder). Trykk «Oppdater» et par
  ganger før du konkluderer med at noe er galt i prompten eller koden.

## Gjenstår

- Debug-loggingen `[UKESOVERSIKT-DEBUG]` (fire korte linjer) står bevisst på. Fjern den når
  ukeoversikten har vært stabil en stund.
- Test `effort: "medium"` på nytt med et rent grunnlag. Forrige test var ugyldig.
- Tilleggslinjer virker (bekreftet 20.11.2026): merket med `+`, vist i lekse-skrift rett under
  riktig aktivitet, for kjøring («🚗 Kjører m/Nicsen»), husk-påminnelser («🛂 Husk pass») og
  oppmøte-instruks fra WhatsApp (Rasmus' trening). Små husk-påminnelser kommer likevel ikke med
  hver gang. Eieren følger med. Mulige grep hvis det blir et problem: (a) test `effort: "medium"`
  (se over), eller (b) gjør husk-/tilleggsinfo til et eget, fast steg i to-trinnsmetoden, slik som
  `skole_funnet`.
- Vurder å kutte kostnaden for Showbie Vision hvis tallene tilsier det, i denne rekkefølgen:
  1. Senk sidetaket fra 10 til 3–4.
  2. Billig klassifisering med Haiku først («skoleinfo eller elevinnlevering?»).
  3. Hopp over åpenbare mønstre som «Foto fra kameraet» og «Skjermbilde». Dette er noe
     risikabelt, siden ukeplanen kan være et bilde.
- **`whatsapp-service` (privat repo) har åpne endepunkter** (sjekket 21.11.2026): `/logout`, `/qr`,
  `/qr-data` og `/fetch-history` krever ikke `API_TOKEN`. Alle som kjenner adressen, kan logge ut
  WhatsApp-koblingen eller skanne QR-koden når den venter på tilkobling. `/` viser navnet på siste
  gruppe. Filen `gitignore` mangler også punktum (`.gitignore`). Ingen hemmeligheter i repoet eller
  historikken. Eieren venter med rettelsen til det blir behov. **Må rettes før repoet eventuelt gjøres
  offentlig.** Plan: tjenesten krever `x-api-token` på disse endepunktene (`/` forblir åpen for
  Railways helsesjekk, men uten gruppenavn), og backend-proxyen (`/whatsapp/status|qr|logout`)
  sender med `API_TOKEN`. Backend merges først.
- Kosmetisk: `whatsapp_status` er definert to ganger i `main.py` (ca. linje 1225). Harmløst.

## Arbeidsflyt

Samme som i frontend (se `familieapp/CLAUDE.md`):
- norsk overalt
- **bekreft logikken før du koder** alt som ikke er trivielt
- utvikle på oppgitt branch, spør før PR og merge, og bruk squash-merge mot `main`

Railway deployer trolig automatisk fra `main` (ikke verifisert). Test lokalt med
`python -m py_compile *.py` når det ikke finnes database eller nøkler. Test prompt- og
budsjettlogikk isolert før levering. Endringer i API-formatet må koordineres med `familieapp`.

## Økter og CLAUDE.md (gjelder alle økter)

- **Hold `CLAUDE.md` oppdatert.** Når en oppgave er ferdig, og før du foreslår PR, skal du
  vurdere om noe fra økten bør inn i `CLAUDE.md`. Det gjelder nye beslutninger, ting som er prøvd
  og forkastet, fallgruver, preferanser og endret oppførsel. Foreslå konkret hva som bør legges
  til eller endres, og ta det med i samme PR hvis eieren sier ja. Si også fra hvis ingenting bør
  endres. `CLAUDE.md` oppdateres ikke av seg selv, og det som bare står i chatten, forsvinner når
  økten er ferdig.
- **Én økt per oppgave eller tema.** Tittelen skal ha formatet `Brief – <tema>`, og økten skal
  ha etiketten `brief`. Velg begge repoene (`familieapp` og `familieapp-backend`) når økten
  starter.
- **Parallelle økter:** hver økt har sin egen branch. Unngå at to økter endrer samme fil samtidig,
  for eksempel `uke.html`, fordi det gir merge-konflikter.
