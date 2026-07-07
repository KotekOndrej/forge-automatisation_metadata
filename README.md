# Framework – On-Prem DB Introspection & dbt Generator

Python nástroj pro automatickou introspekci on-premise databází, ukládání metadat do MS Fabric SQL Database a generování dbt modelů.

---

## Architektura

```
framework/
├── main.py                        # CLI, orchestrace, výběr generátorů
├── auth.py                        # Sdílená Azure AD autentizace (AzureCliCredential)
├── requirements.txt
│
├── config/                        # Konfigurace
│   ├── shared.py                  # Sdílené identifikátory (committed)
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
│   ├── base.py                    # Abstraktní BaseConnector
│   └── sqlserver.py               # SQL Server implementace
│
├── generators/
│   ├── base.py
│   ├── metadata/                  # ObjectGenerator, ColumnGenerator
│   └── dbt/                       # ContractGenerator, ModelGenerator, SourceGenerator, ProjectGenerator
│
├── templates/                     # Jinja2 šablony pro dbt
│
├── git/
│   └── devops_client.py           # Git pull/commit/push proti Azure DevOps
│
└── utils/
    └── type_formatter.py
```

---

## Centrální instalace na PBITS (`forge`)

Doporučený způsob pro sdílenou stanici **PBITS**: jedna instalace na `D:\Programs\fabric_framework`,
ze které tool spouští **každý uživatel** přes globální příkaz `forge`. Žádné klonování per-vývojář,
update na nejnovější verzi jedním příkazem.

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

Per-user stav je **mimo** install adresář (přežije update): `%USERPROFILE%\.forge\local.py`
(osobní cesty k dbt checkoutům) + `%USERPROFILE%\.azure` (`az login` cache).

### Bootstrap (jednou na stanici)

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

### Per-user setup (každý uživatel jednou)

```powershell
forge init      # vytvoří %USERPROFILE%\.forge\local.py
#               → uprav cestu k dbt-bronze, např. LOCAL_REPO_PATHS = {"bronze": r"D:\DBT\Mikulenka\fabric-dbt-bronze"}
az login        # ~90 dní; žádný admin
```

> Metadata-only běhy (`--generators metadata`) `forge init` ani `local.py` **nepotřebují** –
> config se načítá lazy, je potřeba až pro dbt generátory.

### Běžné použití

```powershell
forge --source-id 3 --database L01_Stage --schema sap --objects Material --generators all
forge --version       # vypíše nainstalovaný git SHA
forge update          # stáhne nejnovější verzi + doinstaluje závislosti (bez admina, bez az login)
```

`forge update` aktualizuje na upstream **aktuálně checknuté větve**. Čerstvá instalace klonuje
`main` (default branch), takže update standardně táhne `origin/main`.

> Pokud byl install historicky naklonovaný na feature větvi, přepni ho na main jednou:
> ```powershell
> git -C D:\Programs\fabric_framework fetch origin
> git -C D:\Programs\fabric_framework checkout main
> forge update          # od teď táhne origin/main
> ```

---

## Setup pro nového vývojáře (dev clone, lokální vývoj)

Pro práci na samotném frameworku (ne pro běžné používání – to řeší `forge` výše):

### 1. Instalace
```bash
pip install -r requirements.txt
```

Závislosti:
- Python 3.10+
- ODBC Driver 18 for SQL Server
- `git` nainstalovaný a dostupný v PATH
- Azure CLI (`az`)
- Přístup do Key Vaultu `prd-fabric-kfqj-kv-1` (role *Key Vault Secrets User* nebo vyšší) — bez něj framework nepřečte credentials zdrojových DB

### 2. Lokální konfigurace
```bash
cp config/local.py.example config/local.py
```
V `config/local.py` uprav `LOCAL_REPO_PATHS` na své lokální cesty.

### 3. Azure přihlášení
```bash
az login
```
Cache drží ~90 dní. Framework si tahá AAD tokeny přes `AzureCliCredential` automaticky.

---

## Konfigurace – kam co patří

| Hodnota | Kam | Důvod |
|---------|-----|-------|
| Hesla, UN do on-prem DB | **Key Vault** (`prd-fabric-kfqj-kv-1`) | Skutečná tajemství |
| Fabric SQL endpoint, KV URL, DevOps repo URL | `config/shared.py` (committed) | Veřejné identifikátory, sdílené v týmu |
| `LOCAL_REPO_PATHS` (per-target lokální cesty) | `config/local.py` (gitignored) | Liší se developer od developera |
| Server/port/auth_type on-prem DB | `def.SourceDefinitions.connection_json` ve Fabric | Non-secret metadata zdroje |
| KV secret names pro každý zdroj | `def.SourceDefinitions.key_vault_secrets_json` | Mapping `{field: secret_name}` |

---

## Spuštění

### Default – bez Git operací (lokální zápis)
```bash
# Metadata (jen introspekce do Fabric SQL DB)
python main.py --source-id 3 --database L01_Stage --schema sap --objects Material,Customer

# dbt generátory – cílí lokální repo, BEZ pull/push.
# Cílový target (bronze/silver/...) si určí každý generátor sám.
python main.py --source-id 3 --database L01_Stage --schema sap \
    --objects Material --generators dbt_contract

# Vše (metadata + dbt) lokálně
python main.py --source-id 3 --database L01_Stage --schema sap \
    --objects Material --generators all
```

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
- Při prázdném výsledku (žádné aktivní objekty ve scope) skončí s exit 0
  a hláškou — žádné selhání.

**Příklady:**

```bash
# Regeneruj všechny modely + contracty pro celý zdroj 3
python main.py --source-id 3 --all-active --generators dbt_model,dbt_contract

# Regeneruj všechno (dbt + bucket_mapping) pro DW_STARS / dbo
python main.py --source-id 3 --database DW_STARS --schema dbo --all-active --generators all

# Regeneruj jen sources.yml napříč všemi schematy v DW_STARS
python main.py --source-id 3 --database DW_STARS --all-active --generators dbt_source
```

Při více než jedné `(db, schema)` skupině konsolidace v reportu zobrazí počet
úspěšných běhů per třída napříč skupinami.

### Opt-in Git workflow (pull → feature branch → commit → push → PR URL)
Framework **nepushuje přímo do `main`**. Vytvoří feature branch, pushne ji a vypíše URL
pro vytvoření Pull Requestu proti base branch (typicky `main`).

```bash
# --git bez hodnoty = pushne všechny targety, které generátory potřebují
python main.py --source-id 3 --database L01_Stage --schema sap \
    --objects Material --generators all --git

# --git bronze = pushne jen bronze (i kdyby běžel silver generátor, ten by se přeskočil)
python main.py --source-id 3 --database L01_Stage --schema sap \
    --objects Material --generators all --git bronze

# Více targetů najednou
python main.py ... --generators all --git bronze,silver

# Vlastní jméno branch
python main.py ... --generators all --git --branch feature/dwh-customer

# Vlastní commit zpráva
python main.py ... --generators dbt_contract --git \
    --commit-message "feat: contract pro Material"
```

Po pushi se vypíše URL:
```
📋 Otevři PR proti main:
   https://dev.azure.com/.../pullrequestcreate?sourceRef=dbt-gen/...&targetRef=main
```

**Validace `--git <target>`:** zadaný target musí používat alespoň jeden z vybraných
generátorů. `--git silver` při `--generators dbt_contract` (cílí jen bronze) skončí
chybou — nemá smysl pullovat/pushovat repo, do kterého nikdo nezapisuje.

### Targety – přiřazené přímo ke generátoru
Každý dbt generátor má fixní target přes class atribut `target`:

| Generátor | `target` |
|-----------|----------|
| `DbtContractGenerator` | `bronze` |
| `DbtModelGenerator` | `bronze` |
| `DbtSourceGenerator` | `bronze` |
| `DbtProjectGenerator` | `bronze` |
| `DbtBronzeSelectorsGenerator` | `bronze` |
| `DbtSilverModelGenerator` *(v budoucnu)* | `silver` |

`BucketMappingGenerator` zapisuje do `load.BucketMapping` ve Fabric SQL DB,
nemá `target` a `--git` se ho netýká.

Framework si automaticky podle vybraných generátorů vytáhne potřebné targety
a vyrobí pull/push per unique target. Žádný `--target` CLI flag.

### CLI flagy
| Flag | Povinný | Co dělá |
|------|---------|---------|
| `--source-id` / `--source-name` | Ano (alespoň jeden) | Identifikace zdroje v `def.SourceDefinitions` |
| `--objects` | Ano (bez `--all-active`) | Seznam objektů čárkou (`Customer,Order`). |
| `--database` | Ano (bez `--all-active`) | Název databáze na zdroji. S `--all-active` volitelný — pokud chybí, slouží jako wildcard. |
| `--schema` | Ne (default `dbo`) | S `--all-active` volitelný a slouží jako wildcard, jinak default `dbo`. |
| `--all-active` | Ne | Místo `--objects` vezmi všechny aktivní objekty (`active_flag=1`) z `def.ObjectDefinitions` v scope. Nelze kombinovat s `--objects` ani `--git`. Metadata generátory se přeskočí. |
| `--generators` | Ne (default `metadata`) | Které generátory spustit. Target určuje sám generátor. |
| `--git [target,...]` | Ne (default vypnuto) | Aktivuje pull + push. Bez hodnoty = všechny targety generátorů. S hodnotou = jen vybrané. Bez flagu = jen lokální zápis. |
| `--branch` | Ne | Vlastní jméno feature branch (jinak auto-gen `dbt-gen/{source}/{db}/{schema}/{date}`) |
| `--commit-message` | Ne | Vlastní zpráva pro Git commit |

### Dostupné generátory
| Hodnota `--generators` | Co spustí |
|---|---|
| `metadata` (default) | ObjectGenerator + ColumnGenerator |
| `dbt_contract` | DbtContractGenerator |
| `dbt_model` | DbtModelGenerator |
| `dbt_source` | DbtSourceGenerator |
| `dbt_project` | DbtProjectGenerator |
| `bucket_mapping` | BucketMappingGenerator (píše do `load.BucketMapping`) |
| `dbt_selectors` | DbtBronzeSelectorsGenerator (generuje `selectors.yml` z BucketMapping) |
| `all` | Všechno v pořadí (vč. bucket_mapping a dbt_selectors) |

---

## Datový model (Fabric SQL DB, `def.*` schéma)

### `def.SourceDefinitions`
Registr zdrojových systémů.

| Sloupec | Co obsahuje |
|---------|-------------|
| `connection_json` | **Non-secret metadata** – `{"server":"...","port":1433,"auth_type":"sql"}`. **NIKDY heslo.** |
| `key_vault_secrets_json` | Mapping `{field: secret_name}` – kam v KV najít UN a heslo. Např. `{"username":"dwh-prod-db-user-name","password":"dwh-prod-db-user-password"}` |
| `key_vault_url` | Volitelný override centrálního KV (NULL = default z `config/shared.py`) |

Pro `auth_type='windows'` (Trusted Connection) se `key_vault_secrets_json` nevyplňuje.

### `def.ObjectDefinitions`
Metadata objektů – tabulky/views, write_mode, increment_col.

#### Ruční přejmenování targetu (rename workflow)

`target_table_name` lze v def **ručně přepsat** (UPDATE), typicky při migraci,
kdy se bronze target má jmenovat jinak než zdroj. Příklad: source view
`sales_order_fabric_migration_v` chceš mít v bronze jako `sales_order_v`.

Po ručním přejmenování v def **dál pracuješ s původním source name**:
```bash
# Refresh metadat – uvádíš source name (= def.source_table_name)
python main.py --source-id 3 --database L01_Stage --schema sap \
    --objects sales_order_fabric_migration_v --generators metadata

# Regenerace dbt – stejné source name
python main.py --source-id 3 --database L01_Stage --schema sap \
    --objects sales_order_fabric_migration_v \
    --generators dbt_model,dbt_contract,dbt_source

# Nebo přes --all-active (čte source_table_name z def automaticky)
python main.py --source-id 3 --all-active --generators dbt_model,dbt_contract
```

ObjectGenerator matchuje existující řádek po `source_table_name`
(case-insensitive), `target_table_name` v UPDATE větvi netýká — přejmenování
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
Metadata sloupců.

| Sloupec | Kdo plní | Popis |
|---|---|---|
| `source_column_name` | skript | název přímo ze zdroje (preserves case z INFORMATION_SCHEMA). Při re-introspekci se self-healuje na aktuální case — užitečné, když se ve view změní alias (např. `valid_from` → `Valid_From`). Matching uloženého a aktuálního sloupce probíhá case-insensitive (SQL Server unique constraint je taky CI). |
| `default_column_name` | skript | lowercase název ze zdroje |
| `default_data_type` | skript | datový typ po aplikaci mapování |
| `custom_column_name` | uživatel | přejmenování sloupce v cíli |
| `custom_data_type` | uživatel | přepsání datového typu v cíli |
| `is_primary_key` | skript | server-truth z INFORMATION_SCHEMA.KEY_COLUMN_USAGE. Refresh při každém metadata runu — změna PK ve zdroji propadne do contractu (named constraint `pk_{model_name}`) i do `unique_key` v incremental dbt modelu. |
| `is_active` | uživatel | zda se sloupec použije |
| `is_deleted` | skript | sloupec zmizel ze zdrojové DB |

### `def.DataTypeMapping`
Mapování datových typů per SourceType.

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
| `bucket_code` | uživatel | Stabilní kód (UNIQUE, např. `S3_L01_STAGE_SAP`). `DEFAULT` má speciální sémantiku – fallback bucket. |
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

- `bucket_code <> 'DEFAULT'` (DEFAULT se řeší až jako fallback),
- **alespoň jedno** z `source_definitions_id` / `source_database_name` / `source_schema_name` je NOT NULL (jinak by se bucket "matchoval na všechno"),
- a každé NOT NULL kritérium sedí na aktuální trojici. `NULL` v kritériu = wildcard pro daný rozměr.

**Všechny** matchnuté buckety dostanou raw řádek (M:N). Pokud query vrátí 0, generator použije bucket s `bucket_code='DEFAULT'`. Bez DEFAULT bucketu se objekt přeskočí s varováním.

### Příklad matchingu

Pro CLI `--source-id 3 --database L01_Stage --schema Horeca --objects Customer` a tyto buckety v DB:

| Bucket | source_id | db | schema | Vyhodnocení |
|---|---|---|---|---|
| `DEFAULT` | NULL | NULL | NULL | vyloučen (bucket_code='DEFAULT') |
| `L10_Core` | 3 | `L10_Core` | NULL | source_id sedí, ale db `L10_Core` ≠ `L01_Stage` → **ne** |
| `L01_Stage_Horeca` | 3 | `L01_Stage` | `Horeca` | všechno sedí → **ano** |
| `L01_Stage` (hypotetický per-DB) | 3 | `L01_Stage` | NULL | source_id sedí, db sedí, schema NULL = wildcard → **ano** |

Pokud existuje per-schema bucket I per-DB bucket, Customer skončí v obou (M:N). Pokud to nechceš, drž v BucketInfo jen jednu granularitu pro daný objekt.

### Co uvidíš v konzoli

Generátor vrací různé hlášky podle toho, jak match dopadl. Tady jsou všechny typické scénáře.

**Scénář A — happy path, jeden matching bucket**

CLI: `--objects Customer --generators bucket_mapping`. V DB existuje bucket 7 (`L01_Stage_Horeca`) s kritérii sedícími na CLI.

```
[ BucketMappingGenerator ] Spouštím...
  ✓ Customer (object_id=124) → bucket_id [7]  (inserted=1, updated=0)
```

Čteno: objekt `Customer` má v `def.ObjectDefinitions` `object_id=124`, byl zapsán do bucketu 7, vznikl jeden nový řádek (`inserted=1`), žádný existující řádek se neupdatoval (`updated=0`).

**Scénář B — happy path, víc matching bucketů (M:N)**

Vedle bucketu 7 (per-schema) existuje i bucket 8 (per-DB, `L01_Stage` s `schema=NULL`). Customer matchne oba:

```
[ BucketMappingGenerator ] Spouštím...
  ✓ Customer (object_id=124) → bucket_id [7, 8]  (inserted=1, updated=1)
```

`inserted=1, updated=1` znamená, že v jednom z bucketů Customer už byl (mapping se aktualizoval — refresh `generated_at`, reaktivace pokud byl `active_flag=0`), v druhém ne (vznikl nový řádek). UPSERT logika; tool si nepamatuje, který je který, jen sčítá.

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

### Pracovní recepty (bash)

```bash
# Jen bucket mapping (po metadata generátoru)
python main.py --source-id 3 --database L01_Stage --schema Horeca \
    --objects Customer --generators bucket_mapping

# Bucket mapping + selectors.yml lokálně (bez gitu)
python main.py --source-id 3 --database L01_Stage --schema Horeca \
    --objects Customer --generators bucket_mapping,dbt_selectors

# Plný řetězec: metadata + dbt artefakty + bucket mapping + selectors.yml, push do bronze
python main.py --source-id 3 --database L01_Stage --schema Horeca \
    --objects Customer --generators all --git bronze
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
`write_mode` ∈ `full` / `increment` (uložené v `def.ObjectDefinitions.write_mode`, autodetekce z `valid_from`).

Příklady: `dbt_model_3_full.sql.j2`, `dbt_model_3_increment.sql.j2`, `dbt_model_5_full.sql.j2` (Nielsen), `dbt_model_7_increment.sql.j2` (S4HANA).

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
| `table_name` | `target_table_name` (lowercased, sedí na LH_Raw) |
| `write_mode` | `full` / `increment` |
| `unique_key` | List PK sloupců pro merge, např. `['id', 'version']` (jen u `increment`) |
| `source_columns` | Hotový SELECT seznam s aliasy (custom > default) |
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

## Registrace nového on-prem zdroje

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

---

## Registrace API/REST_API zdroje (Lakehouse)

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
   ```bash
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

---

## Přidání nového dbt targetu (např. silver)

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

---

## Přidání nového typu zdroje (PostgreSQL apod.)

1. Vytvoř `connectors/postgresql.py` – zděď `BaseConnector` a implementuj 3 metody.
2. Registruj v `connectors/__init__.py`:
   ```python
   CONNECTOR_MAP = {
       "sqlserver":  SqlServerConnector,
       "postgresql": PostgreSqlConnector,   # ← přidej
   }
   ```
3. Přidej mapování do `def.DataTypeMapping` pro nový `source_type_id`.

---

## Příklady: přidání K2 a Oracle

**K2 (SQL Server engine)** — sdílí connector s ostatními SQL Server zdroji, takže jen:
1. Řádek v `def.SourceDefinitions` se `source_type_id=1` + secrets v KV (viz *Registrace nového on-prem zdroje*).
2. Šablony `templates/dbt_model_{source_id}_full.sql.j2` (+ `_increment.sql.j2`, pokud nějaký objekt má `write_mode=increment`) — typicky cp ze source 3 a uprav.
3. `def.DataTypeMapping` pro `source_type_id=1` už existuje, reuse.

**Oracle (hypotetický)** — jiný engine, potřebuje navíc connector:
1. `connectors/oracle.py` (zděď `BaseConnector`) + registrace v `connectors/__init__.py` (viz *Přidání nového typu zdroje*).
2. Nový řádek v `def.SourceTypes`, pak `def.SourceDefinitions` s novým `source_type_id`.
3. **Vyplnit `def.DataTypeMapping` pro nový `source_type_id`** — Oracle má `VARCHAR2`, `NUMBER`, `DATE`, … bez mapování model spadne.
4. Šablony stejně jako u K2.

### Na co si dát pozor

- **`log_pipeline_id` (bigint)** je natvrdo v každé model šabloně a contract ho deklaruje. Ingest pipeline pro nový zdroj **musí** ten sloupec do LH_Raw přidávat, jinak model padá na `Invalid column name`.
- **`is_lowercase`** v `def.SourceDefinitions` musí odpovídat tomu, jak ingest sloupce v LH_Raw pojmenovává (mixed case vs lowercase). Nesoulad = `Invalid column name` v SELECTu.
- **`def.DataTypeMapping` je per `source_type_id`** — řádky se mezi typy zdrojů nesdílejí. Nový `source_type_id` = nové řádky (jinak `apply_type_mapping` nic nepřemapuje).
- **Šablony nemají fallback** — chybějící `dbt_model_{source_id}_{write_mode}.sql.j2` = `FileNotFoundError`. Pro mode, který zdroj reálně nepoužívá, šablonu netřeba.
- **`active_flag=0` v `def.ObjectDefinitions`** přeskočí objekt v model, contract i selectors generátoru — záznam v metadatech ale zůstává. `--all-active` taky takový objekt ignoruje (filtruje `active_flag=1`), takže deaktivace v def je spolehlivý killswitch napříč všemi generátory.

---

## Přidání nového generátoru

1. Vytvoř `generators/dbt/{name}_generator.py` – zděď `BaseDbtGenerator`.
2. Implementuj `generate()`, `validate()`, `output_filename`.
3. Registruj v `main.py` v `AVAILABLE_GENERATORS` a `GENERATOR_MAP`.
