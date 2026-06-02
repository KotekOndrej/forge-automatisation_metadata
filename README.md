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
│   └── source_definition.py       # Načtení SourceDefinition + credentials z KV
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

## Setup pro nového vývojáře

### 1. Instalace
```bash
pip install -r requirements.txt
```

Závislosti:
- Python 3.10+
- ODBC Driver 18 for SQL Server
- `git` nainstalovaný a dostupný v PATH
- Azure CLI (`az`)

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
| `DbtSilverModelGenerator` *(v budoucnu)* | `silver` |

Framework si automaticky podle vybraných generátorů vytáhne potřebné targety
a vyrobí pull/push per unique target. Žádný `--target` CLI flag.

### CLI flagy
| Flag | Povinný | Co dělá |
|------|---------|---------|
| `--source-id` / `--source-name` | Ano (alespoň jeden) | Identifikace zdroje v `def.SourceDefinitions` |
| `--database`, `--schema`, `--objects` | Ano | Co načítat ze zdrojové DB |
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
| `all` | Všechno v pořadí |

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

### `def.ColumnDefinitions`
Metadata sloupců.

| Sloupec | Kdo plní | Popis |
|---|---|---|
| `default_column_name` | skript | lowercase název ze zdroje |
| `default_data_type` | skript | datový typ po aplikaci mapování |
| `custom_column_name` | uživatel | přejmenování sloupce v cíli |
| `custom_data_type` | uživatel | přepsání datového typu v cíli |
| `is_active` | uživatel | zda se sloupec použije |
| `is_deleted` | skript | sloupec zmizel ze zdrojové DB |

### `def.DataTypeMapping`
Mapování datových typů per SourceType.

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

## Přidání nového generátoru

1. Vytvoř `generators/dbt/{name}_generator.py` – zděď `BaseDbtGenerator`.
2. Implementuj `generate()`, `validate()`, `output_filename`.
3. Registruj v `main.py` v `AVAILABLE_GENERATORS` a `GENERATOR_MAP`.
