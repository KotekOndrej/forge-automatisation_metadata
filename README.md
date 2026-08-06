# Framework – On-Prem DB Introspection & dbt Generator (`forge`)

Python nástroj pro automatickou introspekci on-premise databází, ukládání metadat do MS Fabric SQL Database a generování dbt modelů. Na PBITS se používá přes globální příkaz **`forge`**.

**Jak číst tenhle dokument:**

- **Používáš forge** (introspekce, doplnění metadat, generování dbt) → [Centrální instalace](#centrální-instalace-na-pbits-forge) a [Použití](#použití).
- **Spravuješ metadata registr nebo buckety** → [Datový model](#datový-model-fabric-sql-db) a [Buckety – workflow](#buckety--workflow).
- **Rozšiřuješ framework** (nový zdroj, šablona, generátor) → [Šablony](#šablony-templates) a [Rozšíření frameworku](#rozšíření-frameworku).

## Obsah

1. [Jak to funguje](#jak-to-funguje)
2. [Pojmy (slovníček)](#pojmy-slovníček) — co je target, flag, generátor, bucket, write_mode…
3. [Centrální instalace na PBITS](#centrální-instalace-na-pbits-forge) — `forge`, reinstalace, per-user setup, běžné použití
4. [Setup pro uživatele](#setup-pro-uživatele-per-user) — per-user config (`forge init`) + dev clone
5. [Konfigurace](#konfigurace--kam-co-patří) — kam patří secrets, shared config, local config
6. [Použití](#použití) — přehled generátorů/flagů/targetů + příklady, enrich, `--all-active`, Git workflow
7. [Datový model](#datový-model-fabric-sql-db) — tabulky `def.*` / `load.*`, kdo je plní a kdo čte
8. [Buckety – workflow](#buckety--workflow) — založení, matching, selectors, konzolové scénáře
9. [Šablony](#šablony-templates) — jak fungují Jinja2 šablony dbt modelů
10. [Rozšíření frameworku](#rozšíření-frameworku) — nový zdroj, target, konektor, generátor + na co si dát pozor

---

## Jak to funguje

```
┌──────────────┐  1) forge metadata     ┌─────────────────────┐  3) forge dbt_*       ┌───────────────────┐
│  on-prem DB  │ ─────────────────────▶ │  Fabric SQL DB      │ ────────────────────▶ │  fabric-dbt-bronze│
│  (DWH, K2…)  │     introspekce        │  def.* registr      │     generování        │  (contracty,      │
└──────────────┘                        │                     │     + PR do main      │   modely, …)      │
                                        │  2) enrich – ruční  │                       └───────────────────┘
                                        │     doplnění PK /   │                                 │
                                        │     increment       │                                 │
                                        └─────────┬───────────┘                                 │
                                                  │ čtou: load.f_*_plan,                        │
                                                  │ GetBucketsAndSourceSystems                  ▼
                                                  ▼                                    dbt run (notebooky)
                                        Fabric pipeline DP_orchestration ──▶ ingest → LH_Raw → DBT_BRONZE → CORE → MARTS
```

1. **`forge --generators metadata`** introspektuje zdrojovou DB a UPSERTne metadata objektů a sloupců do registru (`def.ObjectDefinitions`, `def.ColumnDefinitions`). Autodetekuje inkrementální watermark (`valid_from`) a primární klíče.
2. **Enrich** (třetí krok metadata řetězce) doplní to, co introspekce nezjistí — PK u views, watermark, `write_mode`. Interaktivně, nebo reportem s hotovými UPDATE snippety.
3. **dbt generátory** z registru vygenerují contracty, modely, sources a selectors do bronze repa (lokálně, volitelně s `--git` push + PR).
4. **Fabric pipeline** (`DP_orchestration` → `DP_ingest_*`) čte z registru plán loadů (write_mode, increment_col, BucketMapping) přes `load.f_*_plan` funkce, naloaduje data do `LH_Raw` a spustí dbt notebooky (bronze → core → marts).

Framework tedy **žádná data nepřesouvá** — vyrábí metadata a dbt artefakty; samotný load a transformace běží ve Fabricu.

---

## Pojmy (slovníček)

Nejčastější termíny — když na některý dál narazíš, tady je jednou větou.

| Pojem | Co to je |
|---|---|
| **forge** | Globální příkaz, kterým se tool na PBITS spouští (`forge --source-id …`). V dev clonu totéž jako `python main.py`. |
| **generátor** | Modul, který z metadat něco vyrobí — zápis do registru, dbt soubory, bucket mapping, selektory. Vybíráš přes `--generators`. |
| **flag** | Přepínač příkazové řádky (začíná `--`), např. `--source-id`, `--all-active`, `--git`. Přehled v [CLI flagy](#cli-flagy). |
| **zdroj (source)** | Zdrojový systém (DWH, K2, S4HANA…). Řádek v `def.SourceDefinitions`, v CLI ho určuje `--source-id` / `--source-name`. |
| **objekt** | Jedna tabulka nebo view ze zdroje. Řádek v `def.ObjectDefinitions`. |
| **registr / metadata tabulky** | Tabulky `def.*` a `load.*` ve Fabric SQL DB (`DB_Config`) — popis zdrojů/objektů/sloupců, ne byznys data. Jediný zdroj pravdy. |
| **introspekce** | Načtení struktury zdroje (objekty, sloupce, typy, PK) do registru. Dělá `--generators metadata`. |
| **enrich** | Ruční doplnění metadat, která introspekce nezjistí (PK u views, inkrementální sloupec). Viz [Doplnění metadat](#doplnění-metadat-která-introspekce-nezjistí-enrich). |
| **target** | Cílové dbt repo, kam generátor zapisuje (`bronze`, výhledově `silver`). Určuje si ho každý generátor sám; `--git` volitelně omezuje push. |
| **write_mode** | Jak se objekt loaduje: `full` (celý snapshot) / `increment` (delta) / `increment_scd2` (delta + historie). |
| **increment_col** | Watermark sloupec, podle kterého ingest bere delta (typicky `valid_from`). |
| **efektivní PK** | Výsledný primární klíč objektu = `COALESCE(custom_is_primary_key, default_is_primary_key)`. Pohání `unique_key` v dbt MERGE. |
| **bucket** | Jednotka exekuce — sada objektů, která se v daném okamžiku loaduje/transformuje. `def.BucketInfo` + `load.BucketMapping`. |
| **contract** | dbt `schema.yml` s datovými typy a constrainty (PK, not_null) pro model. Generuje `dbt_contract`. |
| **selector** | Skupina modelů v `selectors.yml` pro `dbt run --selector bucket_<id>`. Generuje `dbt_selectors`. |

---

## Centrální instalace na PBITS (`forge`)

Aby byla zachovaná integrita verzí, existuje jedna instalace na **PBITS**: `D:\Programs\fabric_framework`,
ze které tool spouští **každý uživatel** přes globální příkaz `forge`. Žádné klonování per-vývojář,
update na nejnovější verzi je pak možné jedním příkazem.

Zapouzdření a soubory k jednotné instalaci jsou tyto:

```
D:\Programs\fabric_framework\        ← git clone framework repa (= install root)
├── main.py, config\, generators\, templates\ ...   (versioned)
├── bin\forge.cmd                    ← launcher na PATH
├── scripts\install.ps1              ← bootstrap (venv + pip), bez admina
├── scripts\add-to-path.ps1          ← přidá bin\ na Machine PATH (admin, jednou)
├── scripts\update.ps1               ← `forge update`
├── scripts\init-user.ps1            ← `forge init`
├── .venv\                           ← venv (gitignored, přežije update)
└── config\local.py                  ← fallback config (gitignored)
```

Dále si pak každý vývojář musí řešit per-user soubory **mimo** install adresář (přežije update): `%USERPROFILE%\.forge\local.py`
(osobní cesty k dbt checkoutům) + `%USERPROFILE%\.azure` (`az login` cache).
Umístění `.forge` adresáře jde přebít env proměnnou `FORGE_CONFIG_DIR`.

### Jak přeinstalovat centrální instalaci v případě problému (jednou na stanici)

```powershell
# 1) Klon + závislosti – bez admina (kdokoli s právem zápisu na D:)
git clone https://1873mattoni@dev.azure.com/1873mattoni/fabric-dwh/_git/framework D:\Programs\fabric_framework
D:\Programs\fabric_framework\scripts\install.ps1

# 2) admin setup – PowerShell jako administrator (jednou):
#    přidá forge na Machine PATH + nastaví git safe.directory (system) pro sdílený klon
D:\Programs\fabric_framework\scripts\add-to-path.ps1
```

> Než je `forge` na PATH, jde volat plnou cestou: `D:\Programs\fabric_framework\bin\forge.cmd ...`.
>
> **`fatal: detected dubious ownership`** u jiného uživatele než toho, kdo klonoval: klon vlastní
> instalující uživatel a git ostatním nedůvěřuje (týká se jen `forge --version` / `forge update`,
> ne běžných generátorů). **`forge init` to řeší automaticky** — přidá install adresář do
> per-user global git configu (bez admina). Pokud bys to potřeboval ručně, spusť pod svým účtem:
> `git config --global --add safe.directory D:/Programs/fabric_framework`.
> `forge update` potřebuje funkční git credentials k `framework` originu (Git Credential Manager / PAT).

> Centrální instalace umí brát jako hlavní jakoukoliv větev. Default je main. Pokud bz byl install potřeba z jiné feature větve, přepni ho.
> ```powershell
> git -C D:\Programs\fabric_framework fetch origin
> git -C D:\Programs\fabric_framework checkout main
> forge update          # od teď táhne origin/main
> ```

### Update centrální instalace

```powershell
forge update          # stáhne nejnovější verzi + doinstaluje závislosti (bez admina, bez az login), provede udpate pro všechnz uživatele na stanici
forge --version       # vypíše nainstalovaný git SHA
```

`forge update` aktualizuje na upstream **aktuálně checknuté větve**. Čerstvá instalace klonuje
`main` (default branch), takže update standardně táhne `origin/main`.

---

## Setup pro uživatele (per-user)

Každý, kdo `forge` na PBITS používá, si **jednou** nastaví svůj per-user config — bez admina:

```powershell
forge init      # vytvoří %USERPROFILE%\.forge\local.py
#               → jdi do souboru a uprav si cestu k dbt-bronze, např. LOCAL_REPO_PATHS = {"bronze": r"D:\DBT\Mikulenka\fabric-dbt-bronze"}
az login        # přihlásí tě na ~90 dní
```

### Práce na frameworku (dev clone)

Jen když vyvíjíš **samotný framework** (ne pro běžné používání – to řeší `forge` výše).
V dev clonu se spouští `python main.py` — argumenty jsou identické s `forge`, příklady
v dokumentu fungují 1:1.

1. **Instalace** — `pip install -r requirements.txt`. Závislosti: Python 3.10+, ODBC Driver 18
   for SQL Server, `git` v PATH, Azure CLI (`az`) a přístup do Key Vaultu `prd-fabric-kfqj-kv-1`
   (role *Key Vault Secrets User* nebo vyšší — bez něj framework nepřečte credentials zdrojů).
2. **Lokální konfigurace** — `Copy-Item config\local.py.example config\local.py` a uprav
   `LOCAL_REPO_PATHS` na své cesty.
3. **Azure přihlášení** — `az login` (viz výše).

---

## Konfigurace – kam co patří

| Hodnota | Kam | Důvod |
|---------|-----|-------|
| Hesla, UN do on-prem DB | **Key Vault** (`prd-fabric-kfqj-kv-1`) | Skutečná tajemství |
| Fabric SQL endpoint, KV URL, DevOps repo URL | `config/shared.py` (committed) | Veřejné identifikátory, sdílené v týmu |
| `LOCAL_REPO_PATHS` (per-target lokální cesty) | `config/local.py` / `%USERPROFILE%\.forge\local.py` (gitignored) | Liší se developer od developera |
| `WRITE_MODES`, `INCREMENTAL_COLUMN_CANDIDATES` | `config/shared.py` (committed) | Povolené write_mode hodnoty + kandidáti autodetekce watermarku |
| Server/port/auth_type on-prem DB | `def.SourceDefinitions.connection_json` ve Fabric | Non-secret metadata zdroje |
| KV secret names pro každý zdroj | `def.SourceDefinitions.key_vault_secrets_json` | Mapping `{field: secret_name}` |

---

## Použití

Nejdřív přehled **co lze spustit a jak** (generátory, flagy, kam to zapisuje), pak **příklady**.

### Dostupné generátory

| Hodnota `--generators` | Co spustí |
|---|---|
| `metadata` (default) | ObjectGenerator + ColumnGenerator + MetadataEnrichGenerator |
| `enrich` | MetadataEnrichGenerator (doplnění PK / increment / write_mode — prompt, s `--no-interactive` report) |
| `dbt_contract` | DbtContractGenerator |
| `dbt_model` | DbtModelGenerator |
| `dbt_source` | DbtSourceGenerator |
| `dbt_project` | DbtProjectGenerator |
| `bucket_mapping` | BucketMappingGenerator (píše do `load.BucketMapping`) |
| `dbt_selectors` | DbtBronzeSelectorsGenerator (generuje `selectors.yml` z BucketMapping) |
| `all` | Všechno v pořadí (vč. bucket_mapping a dbt_selectors) |

### CLI flagy

| Flag | Povinný | Co dělá |
|------|---------|---------|
| `--source-id` / `--source-name` | Ano (alespoň jeden) | Identifikace zdroje v `def.SourceDefinitions` |
| `--objects` | Ano (bez `--all-active`) | Seznam objektů čárkou (`Customer,Order`). |
| `--database` | Ano (bez `--all-active`) | Název databáze na zdroji. S `--all-active` volitelný — pokud chybí, slouží jako wildcard. |
| `--schema` | Ne (default `dbo`) | S `--all-active` volitelný a slouží jako wildcard, jinak default `dbo`. |
| `--all-active` | Ne | Místo `--objects` vezmi všechny aktivní objekty (`active_flag=1`) z `def.ObjectDefinitions` v scope. Nelze kombinovat s `--objects` ani `--git`. Metadata generátory se přeskočí (enrich ne). |
| `--generators` | Ne (default `metadata`) | Které generátory spustit. Target určuje sám generátor. |
| `--no-interactive` | Ne | Enrich generátor se neptá — jen vypíše report s UPDATE snippety. Bez TTY (pipe, plánovaný task) platí automaticky. |
| `--git [target,...]` | Ne (default vypnuto) | Aktivuje pull + push. Bez hodnoty = všechny targety generátorů. S hodnotou = jen vybrané. Bez flagu = jen lokální zápis. |
| `--branch` | Ne | Vlastní jméno feature branch (jinak auto-gen `dbt-gen/{source}/{db}/{schema}/{date}`) |
| `--commit-message` | Ne | Vlastní zpráva pro Git commit |

### Targety – kam který generátor zapisuje

Každý dbt generátor má fixní target přes class atribut `target`:

| Generátor | `target` |
|-----------|----------|
| `DbtContractGenerator` | `bronze` |
| `DbtModelGenerator` | `bronze` |
| `DbtSourceGenerator` | `bronze` |
| `DbtProjectGenerator` | `bronze` |
| `DbtBronzeSelectorsGenerator` | `bronze` |
| `DbtSilverModelGenerator` *(v budoucnu)* | `silver` |

`BucketMappingGenerator` a `MetadataEnrichGenerator` zapisují do Fabric SQL DB,
nemají `target` a `--git` se jich netýká.

Framework si automaticky podle vybraných generátorů vytáhne potřebné targety
a vyrobí pull/push per unique target. Žádný `--target` CLI flag.

### Základní běhy (bez Git operací, lokální zápis)

```powershell
# Metadata (introspekce do Fabric SQL DB + enrich report/prompt)
forge --source-id 3 --database L01_Stage --schema sap --objects Material,Customer

# dbt generátory – cílí lokální repo, BEZ pull/push.
# Cílový target (bronze/silver/...) si určí každý generátor sám.
forge --source-id 3 --database L01_Stage --schema sap --objects Material --generators dbt_contract

# Vše (metadata + bucket mapping + dbt + selectors) lokálně
forge --source-id 3 --database L01_Stage --schema sap --objects Material --generators all
```

### Doplnění metadat, která introspekce nezjistí (enrich)

Objekty, u kterých introspekce nenajde PK ani watermark (typicky **views** —
INFORMATION_SCHEMA u nich nemá PK constrainty), by bez doplnění skončily jako
full load + `materialized='table'`. Doplněná metadata odemknou inkrementální
ingest (`write_mode`/`increment_col` čte Fabric pipeline) i incremental+merge
dbt model (`unique_key` z efektivního PK).

Doplňování řeší `MetadataEnrichGenerator` — běží automaticky jako třetí krok
`metadata` / `all` řetězce, nebo samostatně přes `--generators enrich`:

```powershell
# Interaktivní doplnění (default v terminálu) – vypíše sloupce objektu, zeptá se
# na PK, increment sloupec a write_mode, a zapíše odpovědi do registru:
forge --source-id 3 --database L01_Stage --schema sap --objects customer_v --generators enrich

# Hromadný sweep všeho nedoplněného v celém zdroji:
forge --source-id 3 --all-active --generators enrich

# Jen report s hotovými UPDATE snippety (žádné otázky):
forge --source-id 3 --all-active --generators enrich --no-interactive
```

#### Dotazovací proces (prompt režim)

Enrich se ptá jen u objektů, kterým chybí efektivní PK nebo increment pravidlo.
U každého nejdřív vypíše hlavičku a **očíslovaný seznam sloupců**:

```
┌─ customer_v  [view]  object_id=340
│  write_mode=full  increment_col=—  PK=—
│    1. entity_id        varchar(250)         [PK]
│    2. customer_code    varchar(250)
│    3. billing_block    varchar(250) NULL
```

`[PK]` = sloupec už primárním klíčem je, `NULL` = sloupec je nullable. Pak přijdou
**tři otázky za sebou** a nakonec potvrzení.

**1) PK sloupce** (lze vybrat víc najednou)
```
│  PK sloupce (čísla/názvy oddělené čárkou | Enter=beze změny | '-'=žádný PK):
```
- Zadáš `1,2` (čísla) nebo `entity_id, customer_code` (názvy, case-insensitive).
- `Enter` = nechat beze změny, `-` = žádný PK.
- Výběr je **kompletní** PK objektu (co nevybereš, PK nebude). Chybné číslo/název → zeptá se znovu.
- Nullable sloupec ve výběru → varování (contract mu dá `not_null`, ověř, že zdroj v tom sloupci NULLy negeneruje).

**2) Increment sloupec** (jen jeden)
```
│  Increment sloupec (číslo/název | Enter=beze změny | '-'=zrušit):
```
- Watermark sloupec pro delta load (`1` nebo `valid_from`).
- `Enter` = beze změny, `-` = zrušit (NULL).

**3) write_mode**
```
│  write_mode (full/increment/increment_scd2 | Enter=beze změny, teď 'full'):
```
- Jedna z povolených hodnot. Když jsi v kroku 2 vybral increment sloupec a objekt byl `full`, prompt rovnou nabídne `increment` jako default — stačí `Enter`.

**Souhrn + potvrzení**
```
│  Souhrn: PK=entity_id, customer_code  increment_col=valid_from  write_mode=increment
│  Zapsat do registru? [y/N]:
```
- `y` = zapíše, cokoli jiného = nic se nezmění.
- Když jsi u všech tří dal jen `Enter`, objekt se přeskočí automaticky.

Každá otázka jde přeskočit `Enter`em samostatně — klidně doplníš jen PK a increment
necháš na jindy. Bez TTY (pipe, plánovaný task) se místo ptaní použije report režim
(hotové `UPDATE` snippety), takže se běh nikdy nezasekne na čekání na vstup.

**Co se kam zapíše:** vybrané PK sloupce → `ColumnDefinitions.custom_is_primary_key`
(přežívá metadata re-runy), increment sloupec → `ObjectDefinitions.increment_col`,
write_mode → `ObjectDefinitions.write_mode`. Detaily ownership viz
[`def.ColumnDefinitions`](#defcolumndefinitions).

Po doplnění regeneruj dbt artefakty (`--generators dbt_contract,dbt_model`).

> **Poznámky:**
> - Efektivní PK dostane v contractu i implikované `not_null` — pokud view v PK
>   sloupci reálně generuje NULLy, spadne to až při dbt buildu (záměr: merge
>   `unique_key` NULLy mít nesmí).
> - Increment **bez PK** je povolený (ingest umí delta load i bez něj), ale dbt
>   model se downgraduje na full/table, dokud PK nedoplníš.
> - `write_mode='increment_scd2'` má ingest už podchycený (viz
>   [Jak registr čte Fabric ingest](#jak-registr-čte-fabric-ingest-mimo-framework));
>   na dbt straně zatím chybí šablona `dbt_model_3_increment_scd2.sql.j2` — první
>   objekt s tímto modem skončí jasnou chybou strict lookupu, dokud šablona nevznikne.

### Regenerace všeho aktivního ze zdroje (`--all-active`)

Alternativa k `--objects`. Místo manuálního výčtu objektů vezme všechny řádky z
`def.ObjectDefinitions`, které mají `active_flag=1` v zadaném scope. Hodí se,
když chceš znovu vygenerovat dbt artefakty po změně šablon, kontraktu, mappingu
typů apod. — bez nutnosti pamatovat si seznam objektů.

`--all-active` rozšiřuje scope podle toho, **co nevyplníš**:

| CLI | Scope |
|---|---|
| `--source-id 3 --all-active` | všechny `(db, schema)` aktivní v zdroji 3 |
| `--source-id 3 --database DW_STARS --all-active` | všechna schemata v DW_STARS |
| `--source-id 3 --database DW_STARS --schema dbo --all-active` | jen ta jedna trojka |

Zdroj je **vždy povinný** — `--all-active` nikdy nesvede „všechny zdroje".

**Pravidla `--all-active`:**
- Nelze kombinovat s `--objects` (právě jeden režim).
- Nelze kombinovat s `--git` (multi-(db, schema) push by byl nepřehledný; pro
  cílený push použij `--objects`). Push si po regeneraci uděláš ručně.
- Metadata generátory (`ObjectGenerator`/`ColumnGenerator`) se **automaticky
  přeskakují** s warningem — `--all-active` je regenerace dbt artefaktů, ne
  refresh metadat. Pro on-prem introspekci použij `--objects`.
  `MetadataEnrichGenerator` se ale **nepřeskakuje** (čte/píše jen registr) —
  `--all-active --generators enrich` funguje jako hromadný sweep všech objektů
  s chybějícím PK / increment pravidlem.
- Při prázdném výsledku (žádné aktivní objekty ve scope) skončí s exit 0
  a hláškou — žádné selhání.

**Příklady:**

```powershell
# Regeneruj všechny modely + contracty pro celý zdroj 3
forge --source-id 3 --all-active --generators dbt_model,dbt_contract

# Regeneruj všechno (dbt + bucket_mapping) pro DW_STARS / dbo
forge --source-id 3 --database DW_STARS --schema dbo --all-active --generators all

# Regeneruj jen sources.yml napříč všemi schematy v DW_STARS
forge --source-id 3 --database DW_STARS --all-active --generators dbt_source
```

Při více než jedné `(db, schema)` skupině konsolidace v reportu zobrazí počet
úspěšných běhů per třída napříč skupinami.

### Opt-in Git workflow (pull → feature branch → commit → push → PR URL)

Framework **nepushuje přímo do `main`**. Vytvoří feature branch, pushne ji a vypíše URL
pro vytvoření Pull Requestu proti base branch (typicky `main`).

```powershell
# --git bez hodnoty = pushne všechny targety, které generátory potřebují
forge --source-id 3 --database L01_Stage --schema sap --objects Material --generators all --git

# --git bronze = pushne jen bronze (i kdyby běžel silver generátor, ten by se přeskočil)
forge --source-id 3 --database L01_Stage --schema sap --objects Material --generators all --git bronze

# Více targetů najednou
forge ... --generators all --git bronze,silver

# Vlastní jméno branch
forge ... --generators all --git --branch feature/dwh-customer

# Vlastní commit zpráva
forge ... --generators dbt_contract --git --commit-message "feat: contract pro Material"
```

Po pushi se vypíše URL:
```
📋 Otevři PR proti main:
   https://dev.azure.com/.../pullrequestcreate?sourceRef=dbt-gen/...&targetRef=main
```

**Validace `--git <target>`:** zadaný target musí používat alespoň jeden z vybraných
generátorů. `--git silver` při `--generators dbt_contract` (cílí jen bronze) skončí
chybou — nemá smysl pullovat/pushovat repo, do kterého nikdo nezapisuje.

---

## Datový model (Fabric SQL DB)

Framework nedrží metadata v repu — žijí jako **řádky v tabulkách centrální Fabric SQL databáze**
(`DB_Config`; endpoint je v `config/shared.py`). Jsou to tzv. **metadata tabulky**: neobsahují
byznys data, ale *popis* zdrojů, objektů, sloupců a bucketů, podle kterého se řídí jak generování
dbt artefaktů (forge), tak samotný ingest ve Fabricu.

- **Schéma `def.*`** = definice / registr (zdroje, objekty, sloupce, buckety, lookup tabulky).
- **Schéma `load.*`** = runtime vrstva (`load.BucketMapping` = co který bucket loaduje,
  `load.f_*_plan` = plán loadů pro ingest, `load.LogLoad` = fronta běhů).

Tabulky **nezakládá framework** — jejich DDL je provisionováno přímo ve Fabric SQL DB (mimo tento
repo); framework do nich jen **čte a zapisuje řádky**. Řádky vznikají třemi cestami: **introspekcí**
zdroje (`forge --generators metadata`), **ručně / přes `enrich`** (co introspekce nezjistí — PK u
views, increment pravidlo), a **ručně** u lookup tabulek. Registr je pak **jediný zdroj pravdy**
pro forge i pro Fabric ingest.

Přehled tabulek:

| Tabulka | K čemu | Kdo zapisuje | Kdo čte |
|---|---|---|---|
| `def.SourceType` | lookup typů zdrojů (řídí konektor + mapování typů) | ručně | forge |
| `def.SourceDefinitions` | registr zdrojových systémů | ručně | forge, ingest |
| `def.ObjectDefinitions` | objekty (tabulky/views), write_mode, increment_col | forge + ručně/enrich | forge, ingest |
| `def.ColumnDefinitions` | sloupce, typy, PK | forge + ručně/enrich | forge, ingest |
| `def.IncrementDefinitions` | lookup inkrementálních pravidel (okno, typ watermarku) | ručně | ingest |
| `def.DataTypeMapping` | mapování typů per SourceType | ručně | forge |
| `def.ObjectType` | lookup typů objektů pro BucketMapping | ručně | forge |
| `def.BucketInfo` | registr bucketů (jednotka exekuce) | ručně | forge, ingest |
| `load.BucketMapping` | mapping objekt ↔ bucket (M:N) | forge | ingest, forge (selectors) |

### `def.SourceType`

Lookup typů zdrojů. `source_type_id` řídí dvě věci: výběr **konektoru**
(`connectors/__init__.py` → `CONNECTOR_MAP` podle `source_type_name`) a sadu
řádků v [`def.DataTypeMapping`](#defdatatypemapping). `load_source_definition`
dělá INNER JOIN na `SourceType`, takže `SourceDefinitions.source_type_id`
**nesmí být NULL**.

| `source_type_id` | `source_type_name` | Co to je |
|---|---|---|
| 1 | `sqlserver` | On-prem MS SQL Server (i K2 – sdílí engine). |
| 2 | `lakehouse` | Fabric Lakehouse (`LH_Raw`) – API/REST_API zdroje, introspekce přes SQL analytics endpoint. |
| 3 | `sap_hana` | SAP S/4HANA – metadata z Datasphere (parquet + JSON sidecar), v budoucnu i ODBC. Sdílí jeden typ pro obě cesty (rozlišuje `format_type` + konektor). |

Přidání nového typu = řádek zde + konektor v `CONNECTOR_MAP` + řádky v
`def.DataTypeMapping` (viz [Rozšíření frameworku](#rozšíření-frameworku)).

### `def.SourceDefinitions`

Registr zdrojových systémů.

| Sloupec | Co obsahuje |
|---------|-------------|
| `format_type` | **Routing token** – řídí, který konektor se použije a odkud se bere scope. `SQL`/NULL = on-prem DB, `ADLS2` = blob storage, cokoli jiného (`REST_API`, `File`) = Fabric Lakehouse. Viz tabulka níže. |
| `connection_json` | **Non-secret metadata** – tvar se liší podle `format_type` (viz níže). **NIKDY heslo.** |
| `key_vault_secrets_json` | Mapping `{field: secret_name}` – kam v KV najít credentials. Např. `{"username":"dwh-prod-db-user-name","password":"dwh-prod-db-user-password"}` |
| `key_vault_url` | Volitelný override centrálního KV (NULL = default z `config/shared.py`) |

Pro `auth_type='windows'` (Trusted Connection) se `key_vault_secrets_json` nevyplňuje.

#### `format_type` → konektor, scope, tvar `connection_json`

| `format_type` | Konektor | Odkud scope (db/schema/objekty) | `connection_json` |
|---|---|---|---|
| `SQL` / NULL | `SqlServerConnector` (dle `source_type_name`) | CLI `--database` / `--schema` / `--objects`, nebo `--all-active` | `{"server","port","auth_type"}` |
| `ADLS2` | `AdlsConnector` | CLI – **všechny tři povinné**, `--all-active` nepodporováno | `{"metadata_format","storage_account","container","folders"?,"metadata_filename"?}` |
| cokoli jiného (`REST_API`, `File`) | `LakehouseRawConnector` | `connection_json` (`lakehouse_database`/`lakehouse_schema`/`endpoints`) | `{"sql_endpoint","lakehouse_database","lakehouse_schema","endpoints"}` |

Rozhodují funkce `is_adls()` a `is_lakehouse()` ve `fabric/source_definition.py`.
`ADLS2` **není** lakehouse — čte se z blob storage, ne ze SQL endpointu.

### `def.ObjectDefinitions`

Metadata objektů – tabulky/views, write_mode, increment_col.

| Sloupec | Kdo plní | Popis |
|---|---|---|
| `write_mode` | skript + uživatel/enrich | Pokyn pro ingest pipeline. Povolené hodnoty = `config.shared.WRITE_MODES` (`full` / `increment` / `increment_scd2`). **Nastavuje se přes Forge:** `--write-mode <mode>` (enrich generátor; funguje i s `--no-interactive` a i na objektech, kterým jinak nic nechybí) nebo interaktivním `--generators enrich`. Ruční UPDATE není potřeba. ObjectGenerator zakládá `full`; ColumnGenerator povyšuje **jen** `full` → `increment` při autodetekci watermarku — ručně nastavená hodnota (vč. `increment_scd2`) se nikdy nepřepíše ani nedowngraduje. |
| `increment_col` | skript + uživatel/enrich | **Predikát do dotazu na zdroj** — `load.f_S4_plan` z něj staví `AND <increment_col> >= '<last_modified>'`. Má smysl jen u zdrojů, na které se ingest **dotazuje SQL**. U zdrojů řízených složkami (`format_type='ADLS2'`) zůstává **záměrně NULL**: ingest vybírá soubory podle struktury složek a dbt model filtruje přes `log_pipeline_id`, nikdy přes sloupec ze zdroje — enrich to proto u nich nehlásí jako nález. Watermark sloupec pro delta load (effective name). Autodetekce (`config.shared.INCREMENTAL_COLUMN_CANDIDATES`, dnes `valid_from`; první nalezený kandidát vyhrává) plní **jen NULL** — ruční/enrich hodnota má přednost. Re-detekci vynutíš: `UPDATE ... SET increment_col = NULL` + metadata re-run. Konflikt (autodetekce našla jiný sloupec, než je uložený) se jen reportuje. Ingest má vlastní fallback: `NULL` + `write_mode='increment'` → použije `valid_from`. |
| `increment_definitions_id` | uživatel | FK na `def.IncrementDefinitions` — inkrementální okno pro ingest. Framework generátory ho neplní (ruční správa). |

#### Ruční přejmenování targetu (rename workflow)

`target_table_name` lze v def **ručně přepsat** (UPDATE), typicky při migraci,
kdy se bronze target má jmenovat jinak než zdroj. Příklad: source view
`sales_order_fabric_migration_v` chceš mít v bronze jako `sales_order_v`.

Po ručním přejmenování v def **dál pracuješ s původním source name**:

```powershell
# Refresh metadat – uvádíš source name (= def.source_table_name)
forge --source-id 3 --database L01_Stage --schema sap --objects sales_order_fabric_migration_v --generators metadata

# Regenerace dbt – stejné source name
forge --source-id 3 --database L01_Stage --schema sap --objects sales_order_fabric_migration_v --generators dbt_model,dbt_contract,dbt_source

# Nebo přes --all-active (čte source_table_name z def automaticky)
forge --source-id 3 --all-active --generators dbt_model,dbt_contract
```

ObjectGenerator matchuje existující řádek po `source_table_name`
(case-insensitive), `target_table_name` se v UPDATE větvi netýká — přejmenování
přežije re-introspekce.

Kam se `target_table_name` po přejmenování propíše:

| Generátor | Použití `target_table_name` |
|---|---|
| `DbtModelGenerator` | filename `stg_sales_order_v_<db>_<schema>.sql` + `{{ source(..., 'sales_order_v') }}` reference |
| `DbtContractGenerator` | filename `stg_sales_order_v_<db>_<schema>.yml` |
| `DbtSourceGenerator` | `_sources.yml` entry `name: sales_order_v` |
| `BucketMappingGenerator` | (přes object_id, target je jen pro display) |
| `DbtBronzeSelectorsGenerator` | jméno modelu v selectoru přes `stg_{target_table_name}_..._...` |

> ⚠ **Ingest pipeline (mimo framework) musí respektovat `target_table_name`** —
> load do `LH_Raw` zapisovat pod ten cílový název (`sales_order_v`), ne pod
> source název. Jinak dbt model spadne na `Invalid object name`, protože
> hledá tabulku pod target jménem.

#### Konflikt targetu

Pokud na zdroji existuje další objekt, jehož přirozený target by kolidoval
s ručně přejmenovaným (pokračování příkladu: source view `sales_order_v` →
implicitní target `sales_order_v`), ObjectGenerator ho **nezaloží** a vypíše
warning:

```
[ ObjectGenerator ] Spouštím...
  ✗ Konflikt targetu (1):
     - sales_order_v → target 'sales_order_v' v dwhprod_l01_stage_sap už drží source 'sales_order_fabric_migration_v'
     (přejmenuj target ručně, nebo objekt vynech ze --objects)
```

Kontrola probíhá v rámci `(source_definitions_id, target_schema_name)`
a započítá i řádky s `active_flag=0` — deaktivovaný řádek target pořád "drží"
(jinak by se duplicita znovu vyrobila po případné reaktivaci).

Downstream generátory (Column, dbt_*, BucketMapping, Selectors) konfliktní
objekt gracefully přeskočí (nemají v def na čem stavět — `_load_metadata`
nenajde řádek).

### `def.ColumnDefinitions`

Metadata sloupců. Platí **ownership pattern**: `default_*` sloupce skript při
každém metadata runu přepisuje podle zdroje (server-truth), `custom_*` sloupce
vlastní uživatel/enrich a skript se jich **nikdy nedotkne** — ruční hodnoty
přežívají re-runy. Generátory konzumují `COALESCE(custom_*, default_*)`.

| Sloupec | Kdo plní | Popis |
|---|---|---|
| `source_column_name` | skript | název přímo ze zdroje (preserves case z INFORMATION_SCHEMA). Při re-introspekci se self-healuje na aktuální case — užitečné, když se ve view změní alias (např. `valid_from` → `Valid_From`). Matching uloženého a aktuálního sloupce probíhá case-insensitive (SQL Server unique constraint je taky CI). |
| `default_column_name` | skript | lowercase název ze zdroje |
| `default_data_type` | skript | datový typ po aplikaci mapování |
| `custom_column_name` | uživatel | přejmenování sloupce v cíli |
| `custom_data_type` | uživatel | přepsání datového typu v cíli |
| `default_is_primary_key` | skript | server-truth z INFORMATION_SCHEMA.KEY_COLUMN_USAGE. Refresh při každém metadata runu — změna PK ve zdroji propadne do contractu (named constraint `pk_{model_name}`) i do `unique_key` v incremental dbt modelu. U views vždy 0 (INFORMATION_SCHEMA PK constrainty nemá). |
| `custom_is_primary_key` | uživatel/enrich | Override server PK: `NULL` = zdědit default, `1` = přidat PK (typicky views), `0` = explicitně odebrat server PK. **Přežívá metadata re-runy.** Efektivní PK = `COALESCE(custom_is_primary_key, default_is_primary_key)` — používají contract i model generátor. Vyplňuje se přes [enrich](#doplnění-metadat-která-introspekce-nezjistí-enrich) nebo ručně UPDATE. |
| `is_active` | uživatel | zda se sloupec použije |
| `is_deleted` | skript | sloupec zmizel ze zdrojové DB |

> Historická poznámka: sloupec `is_primary_key` byl přejmenován na
> `default_is_primary_key` (jednorázové DDL, v DB_Config už aplikované):
> ```sql
> EXEC sp_rename 'def.ColumnDefinitions.is_primary_key', 'default_is_primary_key', 'COLUMN';
> ALTER TABLE [def].[ColumnDefinitions] ADD [custom_is_primary_key] BIT NULL;
> ```

### `def.IncrementDefinitions`

Lookup inkrementálních pravidel pro **ingest** — jak hluboko za watermark se má
při delta loadu sahat. Odkazuje se z `ObjectDefinitions.increment_definitions_id`.
Plní se ručně; framework generátory ji zatím nespravují (enrich plní jen
`write_mode` / `increment_col` / `custom_is_primary_key`).

| Sloupec | Popis |
|---|---|
| `increment_definitions_id` | PK |
| `description` | popis pravidla (`seven days history`, `sixty days history`, `zero days history`) |
| `incremental_interval_in_days` | okno delta loadu ve dnech; ingest plan funkce používají `COALESCE(..., 0)` (DWH/K2) resp. `COALESCE(..., 7)` (S4), když objekt FK nemá |
| `increment_column_type` | typ watermark sloupce (např. `int`), řídí formát `<last_modified>` hodnoty v ingest filtru |

### `def.DataTypeMapping`

Mapování zdrojových datových typů na cílové, **per `source_type_id` a cílovou
vrstvu**. `ColumnGenerator` ho aplikuje přes `apply_type_mapping` a výsledek
ukládá do `ColumnDefinitions.default_data_type` (viz [`def.ColumnDefinitions`](#defcolumndefinitions)).
Řádky se mezi typy zdrojů nesdílejí — nový `source_type_id` = nové řádky.

| Sloupec | Kdo plní | Popis |
|---|---|---|
| `source_type_id` | ručně | FK na [`def.SourceType`](#defsourcetype). S `target_layer` součást unikátního klíče. |
| `source_data_type` | ručně | zdrojový typ (lowercase, např. `nvarchar`, `decimal`). |
| `target_data_type` | ručně | cílový typ. Buď holý (`varchar` → doplní se délka/přesnost), nebo **full override** se závorkou (`varchar(8000)`, `datetime2(6)`) — pak se vrací beze změny. |
| `use_precision` | ručně | `1` = zachovat délku/přesnost ze zdroje (`nvarchar(250)` → `varchar(250)`); `0` = jen cílový typ bez přesnosti (`int(10,0)` → `bigint`). |
| `target_layer` | ručně | Cílová vrstva: `bronze` (Fabric Warehouse, T-SQL — čte forge) nebo `raw` (Fabric Lakehouse, Spark/Delta typy — referenční pro ingest/notebook, forge nečte). Default `bronze`. Součást unikátního klíče `(source_type_id, source_data_type, target_layer)`. |
| `length_multiplier` | ručně | Násobič délky pro transformaci jednotek. `NULL`/`1` = beze změny. Např. HANA `NVARCHAR(n)` (znaky) → Fabric `VARCHAR(n)` (byty) potřebuje `4` (UTF-8 worst case). |
| `length_offset` | ručně | Přičte se po vynásobení. `NULL`/`0` = nic. Např. hex expanze `VARBINARY(n)` → `VARCHAR(2n+4)` má offset `4`. |
| `max_length_cap` | ručně | Horní strop výsledné délky. `NULL` = bez stropu. Fabric row-store `VARCHAR` má strop `8000`. |
| `default_length` | ručně | Délka použitá, když zdroj délku neuvádí. `NULL` = žádná. |

Vzorec délky (aplikuje `apply_type_mapping`, jen když je `target_data_type` holý
a `use_precision=1`): `n = MIN(length * length_multiplier + length_offset, max_length_cap)`;
chybí-li délka na zdroji, použije se `default_length`. Sloupce `length_*` /
`*_length` jsou `NULL` u typů beze změny jednotek (existující SQL Server mapování
je nevyplňuje → chování se pro ně nemění).

> Historická poznámka: sloupce `target_layer`, `length_multiplier`,
> `length_offset`, `max_length_cap`, `default_length` byly doplněny jednorázovým
> DDL (v DB_Config aplikováno) kvůli podpoře SAP S4/HANA (transformace jednotek
> délky + oddělení bronze/raw mapování). Unikátní klíč byl rozšířen z
> `(source_type_id, source_data_type)` na `(source_type_id, source_data_type, target_layer)`.

### `def.ObjectType`

Lookup tabulka pro `object_type_id` v `load.BucketMapping`.
Generátory ji čtou dynamicky (žádné hardcoded ID v kódu).

| object_type_label | Co to fyzicky je | Kde leží |
|---|---|---|
| `TABLE` | Raw tabulka v Lakehouse `LH_Raw` | Fabric Lakehouse |
| `MODEL` | dbt model (staging/intermediate/mart) | dbt projekt (bronze/silver/gold) |
| `SCHEMATIC MODEL` | Power BI semantic model | Power BI workspace (quick win zatím nepoužívá) |

### `def.BucketInfo`

Registr bucketů – jednotka exekuce S2R/R2B. Jeden bucket = jeden Fabric pipeline
schedule = jedna sada objektů, která se v daném okamžiku načítá/transformuje.

| Sloupec | Kdo plní | Popis |
|---|---|---|
| `bucket_id` | DB | Autoinkrement, hlavní identifikátor (číslo, používá se i ve jménu dbt selectoru). |
| `bucket_label` | uživatel | Čitelný název pro lidi. |
| `bucket_code` | uživatel | Stabilní kód (UNIQUE, např. `S3_L01_STAGE_SAP`). `DEFAULT` má speciální sémantiku – připojuje se každému objektu navíc (full-refresh / safety net). |
| `source_definitions_id` | uživatel | NULL = bucket není vázaný na konkrétní zdroj. Plnit pro běžné per-source buckety. |
| `source_database_name` | uživatel | NULL = celý zdroj. Vyplnit pro bucket vázaný na konkrétní DB. |
| `source_schema_name` | uživatel | NULL = celá DB. Vyplnit pro per-schema bucket. |
| `dbt_project` | uživatel | Volitelný popis dbt projektu, kam selector půjde. Quick win to ignoruje. |
| `failure_policy`, `max_failure_pct`, `delivery_deadline`, `priority`, `composite_pipeline_id`, `maintenance_flag` | uživatel | Pro budoucí orchestraci. Quick win to nepoužívá. |
| `active_flag` | uživatel | 0 = bucket je ignorován matchingem. |

Konvence: jeden bucket pokrývá víc layerů současně (raw + bronze + případně silver/gold).
Mapping na konkrétní objekty je v `load.BucketMapping`.

### `def.BucketDependency`, `def.BucketSchedule`

Definovány, ale quick win je nepoužívá. Zůstanou pro budoucí orchestraci
(Airflow / Fabric pipeline DAG).

### `load.BucketMapping`

Mapping raw objektů na buckety (M:N) – **primárně pro S2R ingest pipeline**.
Plně regenerovaný `BucketMappingGenerator`em pro objekty zpracované v aktuálním běhu.

Quick win vyplňuje **jen raw řádky** (`object_type='TABLE'`, `target_layer='raw'`).
dbt modely se v této tabulce neukládají – `DbtBronzeSelectorsGenerator` si jména
modelů odvozuje join s `def.ObjectDefinitions` podle naming convention
sdílené s `DbtModelGenerator` (`stg_{table}_{db}_{schema}`).

Sloupec `dbt_node_unique_id` zůstává v tabulce nullable – uchován pro budoucí
ruční zápisy cross-cutting bucketů (např. bucket pokrývající jen vybrané
silver/gold modely bez napojení na raw objekt).

| Sloupec | Popis |
|---|---|
| `bucket_id` | FK na `def.BucketInfo` |
| `object_type_id` | FK na `def.ObjectType`. Quick win plní vždy `TABLE`. |
| `object_id` | FK na `def.ObjectDefinitions.object_id` (raw objekt). |
| `dbt_node_unique_id` | Generator nevyplňuje (NULL). Sloupec ponechán pro budoucí ruční zápisy modelových bucketů. |
| `target_layer` | Generator píše vždy `'raw'`. Sloupec ponechán pro budoucí explicit cross-layer zápisy. |
| `active_flag` | 0 = řádek je ignorován selektor generátorem |
| `generated_from` | Generator ho NEVYPLŇUJE (NULL) kvůli `CK_BucketMapping_generated_from` constraintu. Pokud chceš auditovat, přidej `'BucketMappingGenerator'` do whitelistu constraintu nebo ho dropni. |
| `generated_at` | Audit – `SYSUTCDATETIME()` při INSERT i UPDATE (UPSERT). |

**Unique constraint:** `UQ_BucketMapping(bucket_id, object_id)` – jeden objekt
může být v různých bucketech (M:N), ale v rámci jednoho bucketu jednou.

### Jak registr čte Fabric ingest (mimo framework)

Ingest pipeline (`DP_orchestration` → `DP_ingest_dwh` apod.) si plán loadů tahá
z registru přes inline funkce **`load.f_DWH_plan` / `load.f_K2_plan` /
`load.f_S4_plan`** (`@bucket_id`, `@log_pipeline_id`). Co z registru konzumují:

- **Cast-list sloupců** z `ColumnDefinitions` — `COALESCE(custom_*, default_*)`
  jména i typy, jen `is_active=1 AND is_deleted=0`, v `ordinal_position` pořadí.
  Ruční přejmenování/přetypování sloupce se tedy propíše i do ingestu.
- **`write_mode`** (jako `load_type`) + **`increment_col`** — s fallbackem
  `valid_from`, když je `increment_col` NULL a mode `increment`.
- **`incr_expr`** — hotová WHERE šablona per write_mode; `increment_scd2` je
  u DWH/K2 plánu **už podchycený** (varianta filtru s `valid_to`).
- **Inkrementální okno** z `def.IncrementDefinitions` (viz výše).
- **Work queue**: `load.LogLoad` (`load_status='Waiting'`) — orchestrátor si
  před ingestem přes `load.p_Create_LogLoad` zaplánuje objekty bucketu; plan
  funkce vrací jen ty zaplánované.

**PK sloupce ingest vůbec nepoužívá** — efektivní PK slouží čistě dbt straně
(`unique_key` pro merge + contract constrainty). Změny PK metadat tedy ingest
nerozbijí.

---

## Buckety – workflow

0. **(volitelně) `bucket_ensure` generátor** – když pro `(source_id, db, schema)` žádný
   bucket neexistuje (objekty by spadly jen do DEFAULT), Forge v interaktivním terminálu
   nabídne bucket založit (menu per-schema / per-database / per-source, s náhledem
   `bucket_code`) a zapíše ho do `def.BucketInfo`. Ptá se **jednou za běh**. Je součástí
   `all` (běží před `bucket_mapping`, takže bucket vznikne a hned se do něj mapuje). V
   ne-TTY / `--all-active` je no-op. Ruční SQL INSERT (bod 1) je alternativa.
1. **Založit bucket(y)** v `def.BucketInfo` ručně (SQL INSERT) – uveď `bucket_code`,
   `source_definitions_id`, případně `source_database_name`, `source_schema_name`.
2. **Spustit `bucket_mapping` generátor** – tool podle kritérií v BucketInfo
   přiřadí každý objekt do matching bucketu/ů a zapíše do `load.BucketMapping`
   **jeden raw řádek** per (bucket × object) s `object_type='TABLE'` a `target_layer='raw'`.
   Bucket s `bucket_code='DEFAULT'` (pokud existuje) se **připojí ke každému objektu
   navíc** – slouží jako full-refresh / disaster-recovery selector pokrývající všechno.
   Tahle tabulka řídí S2R ingest pipeline ve Fabricu.
3. **Spustit `dbt_selectors` generátor** – přečte raw řádky z BucketMapping,
   joinem s `def.ObjectDefinitions` odvodí jména bronze modelů
   (`stg_{table}_{db}_{schema}`) a vyrobí `selectors.yml` v rootu bronze repa.
   Pipeline ve Fabricu pak volá `dbt run --selector bucket_<id>`.

### Naming konvence pro buckety

| Granularita | `bucket_label` | `bucket_code` | Vyplněná kritéria |
|---|---|---|---|
| **Per-database** | `<db>` (např. `L10_Core`) | `S{source_id}_<DB>` (např. `S3_L10_CORE`) | `source_id` + `database_name` |
| **Per-schema** | `<db>_<schema>` (např. `L01_Stage_Horeca`) | `S{source_id}_<DB>_<SCHEMA>` (např. `S3_L01_STAGE_HORECA`) | `source_id` + `database_name` + `schema_name` |
| **Per-source** | `<source_short>` (např. `DWHPROD`) | `S{source_id}` (např. `S3`) | jen `source_id` |
| **DEFAULT fallback** | `DEFAULT` | `DEFAULT` | nic (všechno NULL) |

Detaily (SLA, popis, owner) jdou do `description`. Tím `bucket_label` zůstává
krátký a `bucket_code` predikovatelný napříč zdroji.

### Matching algoritmus

Generator pro každý objekt sestaví trojici `(source_id, db, schema)` z CLI argumentů a v `def.BucketInfo` najde aktivní buckety, kde:

- `bucket_code <> 'DEFAULT'` (DEFAULT se z matchingu vynechává – připojuje se každému objektu navíc, viz níž),
- **alespoň jedno** z `source_definitions_id` / `source_database_name` / `source_schema_name` je NOT NULL (jinak by se bucket "matchoval na všechno"),
- a každé NOT NULL kritérium sedí na aktuální trojici. `NULL` v kritériu = wildcard pro daný rozměr.

**Všechny** matchnuté buckety dostanou raw řádek (M:N). Bucket s `bucket_code='DEFAULT'`
se navíc **připojí vždy** (full-refresh / disaster-recovery selector musí pokrývat všechny
objekty). Pokud explicit match nic nevrátí, je DEFAULT jediný přiřazený bucket a běh to
reportuje jako `[DEFAULT fallback]`. Bez explicit matche a bez DEFAULT bucketu se objekt
přeskočí s varováním.

### Příklad matchingu

Pro CLI `--source-id 3 --database L01_Stage --schema Horeca --objects Customer` a tyto buckety v DB:

| Bucket | source_id | db | schema | Vyhodnocení |
|---|---|---|---|---|
| `DEFAULT` | NULL | NULL | NULL | vyloučen z matchingu, ale **připojí se vždy navíc** |
| `L10_Core` | 3 | `L10_Core` | NULL | source_id sedí, ale db `L10_Core` ≠ `L01_Stage` → **ne** |
| `L01_Stage_Horeca` | 3 | `L01_Stage` | `Horeca` | všechno sedí → **ano** |
| `L01_Stage` (hypotetický per-DB) | 3 | `L01_Stage` | NULL | source_id sedí, db sedí, schema NULL = wildcard → **ano** |

Pokud existuje per-schema bucket I per-DB bucket, Customer skončí v obou (M:N). Pokud to nechceš, drž v BucketInfo jen jednu granularitu pro daný objekt.

### Co uvidíš v konzoli

Generátor vrací různé hlášky podle toho, jak match dopadl. Tady jsou všechny typické scénáře.

**Scénář A — happy path, jeden matching bucket**

CLI: `--objects Customer --generators bucket_mapping`. V DB existuje bucket 7 (`L01_Stage_Horeca`) s kritérii sedícími na CLI a DEFAULT bucket s id 1.

```
[ BucketMappingGenerator ] Spouštím...
  ✓ Customer (object_id=124) → bucket_id [7, 1]  (inserted=2, updated=0)
```

Čteno: objekt `Customer` má v `def.ObjectDefinitions` `object_id=124`, byl zapsán do bucketu 7 **a navíc do DEFAULT bucketu 1** (ten se připojuje ke každému objektu vždy, pokud existuje). Vznikly dva nové řádky (`inserted=2`), žádný existující řádek se neupdatoval (`updated=0`). Kdyby DEFAULT bucket v DB nebyl, výstup by byl jen `[7]`.

**Scénář B — happy path, víc matching bucketů (M:N)**

Vedle bucketu 7 (per-schema) existuje i bucket 8 (per-DB, `L01_Stage` s `schema=NULL`). Customer matchne oba (+ DEFAULT):

```
[ BucketMappingGenerator ] Spouštím...
  ✓ Customer (object_id=124) → bucket_id [7, 8, 1]  (inserted=2, updated=1)
```

`inserted=2, updated=1` znamená, že v jednom z bucketů Customer už byl (mapping se aktualizoval — refresh `generated_at`, reaktivace pokud byl `active_flag=0`), ve zbylých ne (vznikly nové řádky). UPSERT logika; tool si nepamatuje, který je který, jen sčítá.

**Scénář C — DEFAULT fallback (žádný explicit match)**

CLI cílí na `L01_Stage / Horeca`, ale žádný bucket nemá tato kritéria vyplněná. Customer padá do bucketu s `bucket_code='DEFAULT'`:

```
[ BucketMappingGenerator ] Spouštím...
  ✓ Customer (object_id=124) → bucket_id [1]  (inserted=1, updated=0)  [DEFAULT fallback]

  ℹ  1 objekt(ů) padlo do DEFAULT bucketu.
     Pro explicit match založ bucket v def.BucketInfo s vyplněnými
     source_definitions_id / source_database_name / source_schema_name.
```

Značka `[DEFAULT fallback]` na konci řádku + souhrnný hint za během. Tool **neselhal** — fallback je validní fungovaní. Pokud chceš objekt v specifickém bucketu, založ ho a pusť znovu.

**Scénář D — objekt nenalezen v `def.ObjectDefinitions`**

Pustil jsi `bucket_mapping` pro objekt, který ještě nebyl introspektovaný (nikdy neproběhl `metadata` generátor):

```
[ BucketMappingGenerator ] Spouštím...
  ⚠  Customer přeskočen: objekt nenalezen v def.ObjectDefinitions – spusť nejdřív metadata generátor
```

Tool **neselhal**, jen objekt přeskočil. Generátor pokračuje s dalšími objekty. Fix: pusť napřed `--generators metadata` nebo rovnou `--generators all`.

**Scénář E — žádný match a žádný DEFAULT bucket**

Žádný bucket nematchne kritéria CLI a v DB neexistuje řádek s `bucket_code='DEFAULT'`:

```
[ BucketMappingGenerator ] Spouštím...
  ⚠  Customer přeskočen: žádný explicit match a DEFAULT bucket (bucket_code='DEFAULT') v BucketInfo neexistuje
```

Tool **neselhal**, ale objekt zůstane bez bucketu — ingest pipeline ho nebude umět načíst. Fix: založ buď specifický bucket s kritérii, nebo DEFAULT bucket jako safety net.

**Scénář F — selektor generátor po bucket mappingu**

`--generators dbt_selectors` (nebo `all`) po bucket mappingu vyrobí `selectors.yml`:

```
[ DbtBronzeSelectorsGenerator ] Spouštím...
  ✓ D:\DBT\mikulenkat\fabric-dbt-bronze\selectors.yml
     2 selector(ů), 2 modelů celkem
     - bucket_7: L01_Stage_Horeca (S3_L01_STAGE_HORECA) (1 model)
     - bucket_8: L01_Stage (S3_L01_STAGE) (1 model)
```

Pro každý bucket s aktivními raw řádky v BucketMappingu jeden entry v `selectors.yml`, jméno selectoru = `bucket_<id>`. `selectors.yml` se vždy plně přepíše — aktuální stav DB je source of truth.

### Edge cases a časté situace

| Situace | Co se stane / co s tím |
|---|---|
| **Změnil jsi kritéria bucketu** | Staré mappingy zůstávají, generator je nezná. Smaž osiřelé řádky ručně (`DELETE FROM load.BucketMapping WHERE bucket_id=… AND object_id=…`). |
| **Chceš zrušit bucket** | Místo `DELETE` použij `active_flag=0`. Tool ho přestane matchovat, historie zůstane, FK constraints nepadají. |
| **`inserted=X, updated=Y` v outputu** | UPSERT counter. `updated` = řádek už existoval (refresh timestampu, reaktivace). `inserted` = nový. |
| **Řádek v BucketMappingu má `active_flag=0`** | Další běh ho **automaticky reaktivuje**. Pro permanentní deaktivaci na ten objekt generator nepouštěj. |
| **Objekt v ObjectDefinitions má `active_flag=0`** | Generator to ignoruje — mapping vznikne. Aktivita objektu je signál pro **ingest pipeline**, ne pro mapping. |
| **Argparse otravuje u `dbt_selectors`** | `--source-id/--database/--schema/--objects` musíš zadat, ale generator je ignoruje (čte celou BucketMapping). Dej tam cokoliv. |
| **Cross-cutting bucket bez raw (jen modely)** | Vlož řádek ručně s `object_type_id=MODEL` a `dbt_node_unique_id`. Quick win selektor je neuvidí, dorazí to s budoucím silver/gold generátorem. |

### Pracovní recepty

```powershell
# Jen bucket mapping (po metadata generátoru)
forge --source-id 3 --database L01_Stage --schema Horeca --objects Customer --generators bucket_mapping

# Bucket mapping + selectors.yml lokálně (bez gitu)
forge --source-id 3 --database L01_Stage --schema Horeca --objects Customer --generators bucket_mapping,dbt_selectors

# Plný řetězec: metadata + dbt artefakty + bucket mapping + selectors.yml, push do bronze
forge --source-id 3 --database L01_Stage --schema Horeca --objects Customer --generators all --git bronze
```

---

## Šablony (`templates/`)

Jinja2 šablony, ze kterých dbt generátory renderují výstupy.

### Soubory v `templates/`

| Soubor | Komu patří | Lookup |
|--------|------------|--------|
| `dbt_contract.yml.j2` | `DbtContractGenerator` | Jedna šablona pro všechny zdroje |
| `dbt_model_{source_id}_{write_mode}.sql.j2` | `DbtModelGenerator` | **Strict** podle `source_id` + `write_mode` |

`source_id` = `source_definitions_id` z `def.SourceDefinitions` (to samé, co dáváš do `--source-id`).
`write_mode` ∈ `config.shared.WRITE_MODES` (`full` / `increment` / `increment_scd2`, uložené
v `def.ObjectDefinitions.write_mode`; autodetekce watermarku z `INCREMENTAL_COLUMN_CANDIDATES`,
ruční doplnění přes `enrich` generátor). Nový mode = jen nová šablona, generátor se nemění.
Non-full mode vyžaduje efektivní PK — bez něj model generátor objekt downgraduje na `full`
šablonu s warningem (MERGE bez `unique_key` nejde).

Příklady: `dbt_model_3_full.sql.j2`, `dbt_model_3_increment.sql.j2`, `dbt_model_5_full.sql.j2` (Nielsen), `dbt_model_7_{full,increment,increment_scd2}.sql.j2` (S4HANA).

> **Stejný `write_mode` neznamená stejnou šablonu.** `increment_scd2` u zdroje 3 jen
> upsertuje SCD2 řádky, které už takhle přijdou z ingestu — proto `merge` s klíčem
> `(pk, valid_from)`. U zdroje 7 se SCD2 **odvozuje z CDC událostí**, takže se přestavuje
> celý řetěz dotčeného klíče — proto `delete+insert` s **přirozeným** klíčem. Šablona je
> per zdroj právě proto, aby tohle šlo.

**SCD2 mění i contract.** `increment_scd2` model emituje tři sloupce navíc
(`is_deleted`, `valid_from`, `valid_to`) na úplném konci tabulky. Protože contract má
`enforced: true`, **musí je deklarovat i `dbt_contract.yml.j2`** — jinak dbt model odmítne
na neshodě se smlouvou. `DbtContractGenerator` proto zrcadlí downgrade z model generátoru:
bez efektivního PK spadne objekt na `full` a SCD2 sloupce se neemitují ani v jednom.
Klíč řádku je u SCD2 `(přirozený klíč, valid_from)` — jedna tabulka drží víc verzí
téhož klíče.

**Write_mode-upravený MERGE klíč.** `def.ObjectDefinitions.write_mode` neurčuje jen výběr
šablony — mění i **klíč**. `adjust_pk_for_write_mode()` (`generators/dbt/model_generator.py`)
z efektivního PK odvodí klíč pro MERGE: `increment` zahodí `valid_from` i `valid_to`
(bronze nedrží historii), `increment_scd2` zahodí `valid_to` a `valid_from` naopak doplní
(bronze historii drží). Z výsledku vzniká `unique_key` i `merge_key_columns` — viz tabulka
níže. `full` klíč nemění.

**Žádný fallback** – chybějící šablona = `FileNotFoundError`. Každý zdroj a mode musí mít svůj soubor.

### Custom Jinja2 delimitery v model šablonách

Aby dbt syntaxe (`{{ }}` a `{% %}`) prošla beze změny do výstupu, model šablony používají posunuté delimitery:

| Účel | Framework Jinja2 | dbt Jinja (passthrough) |
|------|------------------|-------------------------|
| Proměnná | `<< var >>` | `{{ var }}` |
| Blok | `<% if ... %>` | `{% if ... %}` |

Contract šablona (`dbt_contract.yml.j2`) tohle nepotřebuje – renderuje se klasickými `{{ }}`/`{% %}`.

### Co generátor do model šablony předává

| Proměnná | Obsah |
|----------|-------|
| `source_name` | `lh_raw_{target_schema}` (zdroj v dbt) |
| `table_name` | Fyzická tabulka v LH_Raw. SQL/Lakehouse zdroje: `target_table_name` (lowercase, target == source). **ADLS2 zdroje: `source_table_name`** — LH_Raw je as-on-source (`3LT_…`), přejmenování na bronze název dělá až model. Řídí `generators.base.raw_source_table_name`. |
| `write_mode` | hodnota z `config.shared.WRITE_MODES` (`full` / `increment` / `increment_scd2`) |
| `unique_key` | List efektivních PK sloupců pro merge, např. `['id', 'version']` (jen u non-full modů; bez efektivního PK se objekt downgraduje na `full`) |
| `source_columns` | Hotový SELECT seznam s aliasy (custom > default). Pro ADLS2 čte `[PascalCase]` a aliasuje na snake_case. |
| `pk_columns` | Efektivní PK jako čárkou oddělený string pro `PARTITION BY` (dedup ve `full` šabloně). Prázdný string = objekt nemá PK. **Není** upravený podle `write_mode` — v increment/SCD2 šabloně použij `merge_key_columns`. |
| `merge_key_columns` | Týž klíč jako `unique_key`, ale jako holý SQL seznam (`customer, valid_from`) pro `PARTITION BY` v dedup CTE. Vzniká z `adjust_pk_for_write_mode()`, tedy ze **stejného** seznamu jako `unique_key` → dedup klíč a MERGE klíč se nemohou rozejít. **Increment a SCD2 šablony musí partitionovat podle něj**, ne podle `pk_columns`: u `increment_scd2` je `pk_columns` bez `valid_from` a dedup by zahodil historické verze ještě před MERGE (tichá ztráta dat). |
| `merge_key_list` | Týž klíč jako Python **list**, aby si šablona mohla v `<% for %>` smyčce postavit JOIN podmínky (`a.col = t.col AND …`) — ze stringu to nejde. Používá SCD2 šablona. |
| `business_columns` | List názvů **business** sloupců, tj. bez technických `__*` a bez `log_pipeline_id`. |
| `scd2_hash_expr` | Hotový argument pro `HASHBYTES('SHA2_256', …)` nad `business_columns` — row hash pro SCD2 change detection. Staví ho `build_scd2_hash_expr()`. |
| `output_columns` | Všechny efektivní názvy sloupců + `log_pipeline_id`, pro finální projekci za dedup CTE. |
| `obj` | Celý `obj_dict` z `def.ObjectDefinitions` – forward-compat pro `bucket_by`, `partition_by`, `cluster_by`, … |

### Auto-generated × custom code separator

Model šablony **musí** obsahovat řádek:
```sql
-- ═══ CUSTOM CODE — edit below this line ═══
```

- Nad separátorem = auto-generated zóna. Přepíše se při každém spuštění.
- Pod separátorem = ruční SQL uživatele. Při regeneraci se **zachová** ze stávajícího souboru.
- Při prvním běhu se použije initial custom kód ze šablony (typicky `SELECT * FROM source`).

### Přidání šablon pro nový zdroj

1. V `def.SourceDefinitions` zjisti `source_definitions_id` zdroje (např. `8` pro nový systém).
2. Zkopíruj existující šablony jako základ:
   ```powershell
   Copy-Item templates\dbt_model_3_full.sql.j2      templates\dbt_model_8_full.sql.j2
   Copy-Item templates\dbt_model_3_increment.sql.j2 templates\dbt_model_8_increment.sql.j2
   ```
3. Uprav specifika zdroje (jiná materializace, hashkey CTE, custom WHERE filtr...). Zachovej **CUSTOM_SEPARATOR** řádek.
4. Když zdroj nepotřebuje increment (nebo full), prostě tu šablonu nedělej – framework ji vyžaduje jen pro write_mode, který reálně používá nějaký objekt zdroje.

---

## Rozšíření frameworku

### Struktura repa

```
framework/
├── main.py                        # CLI, orchestrace, výběr generátorů
├── auth.py                        # Sdílená Azure AD autentizace (AzureCliCredential + browser fallback)
├── requirements.txt
│
├── bin/
│   └── forge.cmd                  # Globální launcher pro centrální instalaci
│
├── scripts/                       # install / update / init-user / add-to-path (forge)
│
├── config/                        # Konfigurace
│   ├── shared.py                  # Sdílené identifikátory + WRITE_MODES, INCREMENTAL_COLUMN_CANDIDATES (committed)
│   ├── local.py.example           # Šablona per-developer configu (committed)
│   └── local.py                   # Per-developer hodnoty (gitignored)
│
├── vault/
│   └── client.py                  # Key Vault klient (singleton, sdílí credential s auth.py)
│
├── fabric/
│   ├── connection.py              # Připojení k Fabric SQL DB
│   ├── source_definition.py       # Načtení SourceDefinition + credentials z KV
│   └── active_objects.py          # Helper pro --all-active (čte def.ObjectDefinitions)
│
├── connectors/
│   ├── base.py                    # Abstraktní BaseConnector (+ default fetch_columns = SQL cesta)
│   ├── sqlserver.py               # SQL Server implementace
│   ├── lakehouse_raw.py           # Fabric Lakehouse (API/REST_API zdroje, AAD token)
│   └── adls.py                    # ADLS2 blob storage (SPN) + format handlery (datasphere_json)
│
├── generators/
│   ├── base.py                    # Lifecycle + sdílené čtení metadat + effective_is_primary_key
│   ├── metadata/                  # ObjectGenerator, ColumnGenerator, MetadataEnrichGenerator
│   ├── dbt/                       # Contract, Model, Source, Project, BronzeSelectors generátory
│   └── bucket/                    # BucketEnsureGenerator (def.BucketInfo) + BucketMappingGenerator (load.BucketMapping)
│
├── templates/                     # Jinja2 šablony pro dbt
│
├── tests/                         # Offline testy (bez DB/sítě) – viz níže
│
├── git/
│   └── devops_client.py           # Git pull/commit/push proti Azure DevOps
│
└── utils/
    ├── naming.py                  # Bronze naming konvence (model, target schema, cesty) + S4 naming
    └── type_formatter.py
```

### Testy

`tests/` obsahuje **offline** testy čisté logiky (naming, type mapping, skládání
sloupců pro model, render šablony). Nesahají na DB, KV ani ADLS — nepotřebují
`az login`. Každý soubor je samostatně spustitelný skript (žádný pytest):

```powershell
# dev clone
.venv\Scripts\python.exe tests\test_naming.py
.venv\Scripts\python.exe tests\test_type_formatter.py
.venv\Scripts\python.exe tests\test_model_columns.py
.venv\Scripts\python.exe tests\test_dbt_model_7_template.py

# všechny naráz
Get-ChildItem tests -Filter test_*.py | ForEach-Object { .venv\Scripts\python.exe $_.FullName }
```

Každý soubor vypíše `PASS`/`FAIL` po testech a skončí nenulovým exit codem, když
něco spadne. Připojení k Fabricu / ADLS se ověřuje smoke testem konektoru
(`.venv\Scripts\python.exe -m connectors.adls`), ne v `tests/`.

### Registrace nového on-prem zdroje

1. **Přidej secrets do KV** (`prd-fabric-kfqj-kv-1`):
   - `{system}-db-user-name`
   - `{system}-db-user-password`

2. **Vlož řádek do `def.SourceDefinitions`**:
   ```sql
   INSERT INTO [def].[SourceDefinitions]
     (source_name, short_name, source_type_id, format_type,
      key_vault_url, key_vault_secrets_json, connection_json, is_lowercase)
   VALUES
     ('NEWSYS', 'newsys', 1, 'SQL',
      'https://prd-fabric-kfqj-kv-1.vault.azure.net/',
      '{"username":"newsys-db-user-name","password":"newsys-db-user-password"}',
      '{"server":"NEWSYS","port":1433,"auth_type":"sql"}',
      1);
   ```

3. Spusť introspekci přes `--source-name NEWSYS` nebo `--source-id <new_id>`.

### Příklady: přidání K2 a Oracle

**K2 (SQL Server engine)** — sdílí connector s ostatními SQL Server zdroji, takže jen:
1. Řádek v `def.SourceDefinitions` se `source_type_id=1` + secrets v KV (viz *Registrace nového on-prem zdroje*).
2. Šablony `templates/dbt_model_{source_id}_full.sql.j2` (+ `_increment.sql.j2`, pokud nějaký objekt má `write_mode=increment`) — typicky cp ze source 3 a uprav.
3. `def.DataTypeMapping` pro `source_type_id=1` už existuje, reuse.

**Oracle (hypotetický)** — jiný engine, potřebuje navíc connector:
1. `connectors/oracle.py` (zděď `BaseConnector`) + registrace v `connectors/__init__.py` (viz *Přidání nového typu zdroje*).
2. Nový řádek v `def.SourceTypes`, pak `def.SourceDefinitions` s novým `source_type_id`.
3. **Vyplnit `def.DataTypeMapping` pro nový `source_type_id`** — Oracle má `VARCHAR2`, `NUMBER`, `DATE`, … bez mapování model spadne.
4. Šablony stejně jako u K2.

### Přidání nového typu zdroje (PostgreSQL apod.)

1. Vytvoř `connectors/postgresql.py` – zděď `BaseConnector` a implementuj 3 metody.
2. Registruj v `connectors/__init__.py`:
   ```python
   CONNECTOR_MAP = {
       "sqlserver":  SqlServerConnector,
       "postgresql": PostgreSqlConnector,   # ← přidej
   }
   ```
3. Přidej mapování do `def.DataTypeMapping` pro nový `source_type_id`.

### Registrace API/REST_API zdroje (Lakehouse)

API zdroje se **neintrospektují z on-prem DB**, ale z Fabric Lakehouse (`LH_Raw`) přes
SQL analytics endpoint (OneLake = úložiště dat, SQL endpoint = T-SQL vrstva, kde Forge
čte `INFORMATION_SCHEMA`). Data dorazí až ingestem (Copy Activity), takže Forge nejdřív
založí objekty jako **předregistrace** (jen jméno, `object_type` NULL, bez sloupců) a
metadata doplní až druhý běh po nalodování. Připojení jde přes stejný AAD token jako
Fabric SQL, žádné Key Vault.

1. **Vlož řádek do `def.SourceDefinitions`** s `format_type='REST_API'` a platným
   `source_type_id` (např. typ `lakehouse` v `def.SourceType`; `load_source_definition`
   dělá INNER JOIN na `SourceType`, takže `source_type_id` NESMÍ být NULL).
   `connection_json` drží připojení + scope:
   ```json
   {
     "sql_endpoint":       "<workspace>.datawarehouse.fabric.microsoft.com",
     "lakehouse_database": "LH_Raw",
     "lakehouse_schema":   "api_cdp_dbo",
     "endpoints":          ["competitions_mattoni1873"]
   }
   ```
   - `endpoints` = **autorita objektů** (1 API = 1, někdy pár tabulek); klíč v JSON, ne sloupec.
   - `lakehouse_schema` = kam ingest lodí; zároveň `target_schema` pro dbt source.
   - `short_name` doporučeno s prefixem `api_` (pipeline `contains(output,'api_')`).

2. **Scope je z connection_json, ne z CLI.** Pro API stačí `--source-id` –
   `--database`/`--schema`/`--objects` se ignorují (Forge vypíše info a v banneru ukáže
   resolvnutý scope, ať uživatel vidí, s čím pracuje). SQL zdroje běží na CLI jako dnes.

3. **Bootstrap flow:**
   ```powershell
   forge --source-id <ID> --generators metadata                     # předregistrace (bez sloupců)
   forge --source-id <ID> --generators bucket_ensure,bucket_mapping # bucket + mapping
   #  → pusť ingest pipeline (DP_orchestration) → data v LH_Raw.<lakehouse_schema>
   forge --source-id <ID> --generators metadata                     # doplní object_type + sloupce
   forge --source-id <ID> --generators dbt_model,dbt_contract,dbt_source,dbt_project,dbt_selectors
   ```
   Cyklus se nezacyklí, protože `bucket_mapping` potřebuje jen `object_id` (sloupce ignoruje).

4. `object_type` předregistrace se ukládá jako `NULL` (nebo `'unset'`, když sloupec
   `def.ObjectDefinitions.object_type` má NOT NULL constraint – viz `PREREGISTERED_OBJECT_TYPE`
   v `object_generator.py`). Re-run po ingestu ho přepíše na `base_table`/`view`.

### Registrace ADLS2 zdroje (SAP S4 / Datasphere)

Zdroje, kde struktura **není v žádné DB**, ale v souborech na Azure Data Lake
Storage Gen2. SAP Datasphere exportuje S/4HANA tabulky jako parquet + JSON sidecar
(`.sap.partfile.metadata`), který nese sloupce, HANA typy a PK. Forge se připojí
na blob storage, sidecar naparsuje a zapíše z něj `def.ObjectDefinitions` /
`def.ColumnDefinitions` — stejně, jako by šlo o `INFORMATION_SCHEMA`.

1. **Přidej SPN secrets do KV** (`prd-fabric-kfqj-kv-1`) — service principal
   s rolí **Storage Blob Data Reader** (nebo Contributor) na storage accountu.
   SPN místo `az login`, protože celý tým má KV přístup, ale ne nutně Storage RBAC.

2. **Vlož řádek do `def.SourceDefinitions`** s `format_type='ADLS2'` a platným
   `source_type_id` (dnes `3` = `sap_hana`):
   ```json
   {
     "metadata_format":   "datasphere_json",
     "storage_account":   "prdfabrickfqjynest01",
     "container":         "sap",
     "folders":           ["fact_tables", "code_lists"],
     "metadata_filename": ".sap.partfile.metadata"
   }
   ```
   a `key_vault_secrets_json` se SPN mappingem:
   ```json
   {
     "tenant_id":     "tenant-id",
     "client_id":     "storage-account-spn-object-id",
     "client_secret": "storage-account-spn-secret"
   }
   ```
   `metadata_format` vybírá **format handler** v `connectors/adls.py` (co je ve
   složkách a jak se to parsuje). Jiný ADLS zdroj = nový handler v `_FORMATS`,
   beze změny připojení. `folders` a `metadata_filename` mají defaulty.

3. **Scope je z CLI a všechny tři části jsou povinné** (`--all-active` není
   podporováno). Mapování je metadata-driven, žádné S4 special-casing:

   | CLI flag | Význam u ADLS | Příklad |
   |---|---|---|
   | `--database` | SAP systém | `qs4` |
   | `--schema` | klient | `c_300` |
   | `--objects` | zdrojové názvy tabulek, **case-sensitive** (blob cesty se nelowercasují) | `3LT_BILLING_DOCUMENT_HEADER` |

   Z toho vypadne genericky `target_schema = s4_qs4_c_300` (`{short}_{db}_{schema}`).
   ADLS blob root skládá konektor jako `{database}_{client}` = `qs4_300`
   (`sap/qs4_300/fact_tables/3LT_.../`).

4. **Raw ≠ Bronze název.** Jediné S4 specifikum v naming je název tabulky:
   `ObjectGenerator` uloží `source_table_name` = původní `3LT_…` (co ingest zapíše
   do LH_Raw) a `target_table_name` = bronze název bez Datasphere prefixu
   (`billing_document_header`, u `code_lists` navíc `_c`). Prefix k uříznutí je
   `S4_DEFAULT_PREFIX_PATTERN` v `utils/naming.py`, přebitelný přes
   `connection_json.source_prefix_pattern`. Sloupce jdou PascalCase → snake_case
   (`pascal_to_snake`), originál drží `source_column_name`.

5. **Běh:**
   ```powershell
   forge --source-name S4 --database qs4 --schema c_300 `
         --objects 3LT_BILLING_DOCUMENT_HEADER --generators metadata
   forge --source-name S4 --database qs4 --schema c_300 `
         --objects 3LT_BILLING_DOCUMENT_HEADER `
         --generators dbt_model,dbt_contract,dbt_source
   ```

6. **Délky typů se transformují.** HANA `NVARCHAR(n)` je v znacích, Fabric
   `VARCHAR(n)` v bytech — proto mají `sap_hana` řádky v `def.DataTypeMapping`
   vyplněné `length_multiplier` / `length_offset` / `max_length_cap`
   (viz [`def.DataTypeMapping`](#defdatatypemapping)). Mapování se aplikuje
   **jednou**, v `ColumnGeneratoru`; model generátor už přemapovaný
   `default_data_type` znovu nemapuje.

7. **Ingest do LH_Raw není součástí Forge.** Data z ADLS2 do `LH_Raw` lodí
   samostatný Fabric notebook (repo `fabric-dwh-framework`), řízený stejným
   registrem. Forge z něj jen čte přes dbt `source()`.

### Přidání nového dbt targetu (např. silver)

1. V `config/shared.py` přidej do `DBT_TARGETS`:
   ```python
   "silver": {
       "repo_url":    "https://dev.azure.com/.../fabric-dbt-silver",
       "base_branch": "main",
   },
   ```
2. V `config/local.py` přidej do `LOCAL_REPO_PATHS`:
   ```python
   "silver": r"D:\DBT\YOUR_NAME\fabric-dbt-silver",
   ```
3. Vytvoř generátor co cílí silver (např. v `generators/dbt/silver_model_generator.py`):
   ```python
   class DbtSilverModelGenerator(BaseDbtGenerator):
       target = "silver"   # ← framework podle toho ví, do kterého repa zapsat
       ...
   ```
4. Registruj ho v `main.py` (`AVAILABLE_GENERATORS` + `GENERATOR_MAP`).

### Přidání nového generátoru

1. Vytvoř `generators/dbt/{name}_generator.py` – zděď `BaseDbtGenerator`.
2. Implementuj `generate()` (a případně přepiš `validate()` / `post_generate()`).
3. Registruj v `main.py` v `AVAILABLE_GENERATORS` a `GENERATOR_MAP`.

### Na co si dát pozor

- **`log_pipeline_id` (bigint)** je natvrdo v každé model šabloně a contract ho deklaruje. Ingest pipeline pro nový zdroj **musí** ten sloupec do LH_Raw přidávat, jinak model padá na `Invalid column name`.
- **`is_lowercase`** v `def.SourceDefinitions` musí odpovídat tomu, jak ingest sloupce v LH_Raw pojmenovává (mixed case vs lowercase). Nesoulad = `Invalid column name` v SELECTu.
- **`def.DataTypeMapping` je per `source_type_id` a `target_layer`** — řádky se mezi typy zdrojů nesdílejí. Nový `source_type_id` = nové řádky (jinak `apply_type_mapping` nic nepřemapuje). Forge čte vrstvu `bronze`; `raw` řádky jsou referenční pro ingest/notebook.
- **Šablony nemají fallback** — chybějící `dbt_model_{source_id}_{write_mode}.sql.j2` = `FileNotFoundError`. Pro mode, který zdroj reálně nepoužívá, šablonu netřeba.
- **`active_flag=0` v `def.ObjectDefinitions`** přeskočí objekt v model, contract i selectors generátoru — záznam v metadatech ale zůstává. `--all-active` taky takový objekt ignoruje (filtruje `active_flag=1`), takže deaktivace v def je spolehlivý killswitch napříč všemi generátory.
- **Nový zdroj s views** — introspekce u views nenajde PK ani watermark; hned po prvním `metadata` runu projdi enrich (`--generators enrich`), jinak všechno pojede full/table.
