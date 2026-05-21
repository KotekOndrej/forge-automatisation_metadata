# Framework – On-Prem DB Introspection & dbt Generator

Python nástroj pro automatickou introspekci on-premise databází, ukládání metadat do MS Fabric SQL Database a generování dbt modelů.

---

## Architektura

```
project/
├── main.py                        # CLI, orchestrace, výběr generátorů
├── auth.py                        # Sdílená Azure AD autentizace
├── requirements.txt
│
├── fabric/
│   ├── connection.py              # Připojení k Fabric SQL DB
│   └── source_definition.py      # Načtení SourceDefinition, DataTypeMapping, credentials
│
├── connectors/
│   ├── base.py                    # Abstraktní BaseConnector
│   └── sqlserver.py               # SQL Server implementace
│
├── generators/
│   ├── base.py                    # BaseGenerator, BaseMetadataGenerator, BaseDbtGenerator
│   ├── metadata/
│   │   ├── object_generator.py    # Introspekce + zápis ObjectDefinitions
│   │   └── column_generator.py    # Introspekce + zápis ColumnDefinitions
│   └── dbt/
│       └── contract_generator.py  # Generování dbt contract (schema.yml)
│
├── templates/
│   └── dbt_contract.yml.j2        # Jinja2 šablona pro dbt contract
│
├── git/
│   ├── config.py                  # Azure DevOps URL, lokální cesta repozitáře
│   └── devops_client.py           # Git clone/pull, commit, push
│
└── utils/
    └── type_formatter.py          # Pomocné funkce pro datové typy
```

---

## Instalace

```bash
pip install -r requirements.txt
```

### Závislosti
- Python 3.10+
- ODBC Driver 18 for SQL Server
- `git` nainstalovaný a dostupný v PATH

---

## Konfigurace


### 1. Autentizace
Přihlášení probíhá automaticky přes interaktivní okno prohlížeče při prvním spuštění. Jeden přihlašovací token je sdílen pro Fabric SQL DB i Azure DevOps Git.

---

## Spuštění

```bash
# Pouze metadata (introspekce + zápis do Fabric SQL DB)
python main.py --source-id 3 --database L01_Stage --schema sap --objects Material,Customer

# Pouze dbt contract
python main.py --source-id 3 --database L01_Stage --schema sap --objects Material --generators dbt_contract

# Metadata + dbt contract
python main.py --source-id 3 --database L01_Stage --schema sap --objects Material --generators metadata,dbt_contract

# Vše + push do Azure DevOps
python main.py --source-id 3 --database L01_Stage --schema sap --objects Material --generators all

# Vlastní commit zpráva
python main.py --source-id 3 --database L01_Stage --schema sap --objects Material --generators dbt_contract --commit-message "feat: contract pro Material"

# Nápověda
python main.py --help
```

### Dostupné generátory

| Hodnota | Co spustí |
|---|---|
| `metadata` | ObjectGenerator + ColumnGenerator (default) |
| `dbt_contract` | DbtContractGenerator |
| `dbt_model` | DbtModelGenerator (připraveno) |
| `dbt_source` | DbtSourceGenerator (připraveno) |
| `all` | Všechny generátory v pořadí |

---

## Datový model (Fabric SQL DB)

### `def.SourceType`
Typy zdrojových systémů (sqlserver, postgresql, ...).

### `def.SourceDefinitions`
Registr zdrojových systémů – connection string nebo odkaz na Key Vault.

### `def.DataTypeMapping`
Mapování datových typů per SourceType (např. `tinyint` → `int`).

### `def.ObjectDefinitions`
Metadata objektů (tabulky, views) – název, schéma, write_mode, inkrementální sloupec.

### `def.ColumnDefinitions`
Metadata sloupců – datové typy, PK, nullable, default/custom názvy a typy.

| Sloupec | Kdo plní | Popis |
|---|---|---|
| `default_column_name` | skript | lowercase název ze zdroje |
| `default_data_type` | skript | datový typ po aplikaci mapování |
| `custom_column_name` | uživatel | přejmenování sloupce v cíli |
| `custom_data_type` | uživatel | přepsání datového typu v cíli |
| `is_active` | uživatel | zda se sloupec použije v dalším zpracování |
| `is_deleted` | skript | sloupec zmizel ze zdrojové DB |

---

## Přidání nového typu zdroje

1. Vytvoř `connectors/postgresql.py` – zděď `BaseConnector` a implementuj 3 metody
2. Registruj v `connectors/__init__.py`:
```python
from connectors.postgresql import PostgreSqlConnector

CONNECTOR_MAP = {
    "sqlserver":  SqlServerConnector,
    "postgresql": PostgreSqlConnector,   # ← přidej
}
```
3. Přidej mapování do `def.DataTypeMapping` pro nový `source_type_id`

---

## Přidání nového generátoru

1. Vytvoř `generators/dbt/model_generator.py` – zděď `BaseDbtGenerator`
2. Implementuj `generate()`, `validate()`, `output_filename`
3. Registruj v `main.py`:
```python
from generators.dbt.model_generator import DbtModelGenerator

AVAILABLE_GENERATORS = {
    ...
    "DbtModelGenerator": DbtModelGenerator,
}
```