import argparse
import sys
from datetime import date

from fabric.source_definition import load_source_definition, load_type_mappings, get_credentials
from connectors import get_connector
from generators.metadata.object_generator import ObjectGenerator
from generators.metadata.column_generator import ColumnGenerator
from generators.dbt.model_generator    import DbtModelGenerator
from generators.dbt.contract_generator import DbtContractGenerator
from generators.dbt.source_generator   import DbtSourceGenerator
from generators.dbt.project_generator  import DbtProjectGenerator


# ============================================================
# Registr generátorů
# ============================================================
GENERATOR_MAP = {
    "metadata":     ["ObjectGenerator", "ColumnGenerator"],
    "dbt_model":    ["DbtModelGenerator"],
    "dbt_contract": ["DbtContractGenerator"],
    "dbt_source":   ["DbtSourceGenerator"],
    "dbt_project":  ["DbtProjectGenerator"],
    "all":          ["ObjectGenerator", "ColumnGenerator", "DbtContractGenerator", "DbtSourceGenerator", "DbtModelGenerator", "DbtProjectGenerator"],
}

AVAILABLE_GENERATORS = {
    "ObjectGenerator":      ObjectGenerator,
    "ColumnGenerator":      ColumnGenerator,
    "DbtModelGenerator":    DbtModelGenerator,
    "DbtContractGenerator": DbtContractGenerator,
    "DbtSourceGenerator":   DbtSourceGenerator,
    "DbtProjectGenerator":  DbtProjectGenerator,
}

DBT_GENERATORS = {"DbtModelGenerator", "DbtContractGenerator", "DbtSourceGenerator", "DbtProjectGenerator"}


# ============================================================
# CLI
# ============================================================
parser = argparse.ArgumentParser(description="On-Prem DB Introspection & dbt Generator")

parser.add_argument("--source-id",       type=int, default=None, help="ID zdroje z SourceDefinitions")
parser.add_argument("--source-name",     type=str, default=None, help="Název zdroje z SourceDefinitions")
parser.add_argument("--database",        type=str, required=True, help="Název databáze na zdroji")
parser.add_argument("--schema",          type=str, default="dbo", help="Název schématu (default: dbo)")
parser.add_argument("--objects",         type=str, required=True, help="Objekty oddělené čárkou: Customer,Order")
parser.add_argument("--generators",      type=str, default="metadata",
                    help=f"Generátory k spuštění (default: metadata). Dostupné: {list(GENERATOR_MAP.keys())}")
parser.add_argument("--commit-message",  type=str, default=None,
                    help="Commit zpráva pro Git push. Pokud není zadána, použije se automatický formát.")
parser.add_argument("--no-git",          action="store_true",
                    help="Přeskoč Git pull i push. Generátory zapisují přímo do LOCAL_REPO_PATH z git/config.py.")

args = parser.parse_args()

if not args.source_id and not args.source_name:
    parser.error("Zadej alespoň --source-id nebo --source-name.")

source_id     = args.source_id
source_name   = args.source_name
database_name = args.database
schema_name   = args.schema
object_list   = [o.strip() for o in args.objects.split(",") if o.strip()]

if not object_list:
    parser.error("--objects nesmí být prázdný.")

# Výběr generátorů
requested_keys  = [k.strip() for k in args.generators.split(",")]
generator_names = []
for key in requested_keys:
    if key not in GENERATOR_MAP:
        parser.error(f"Neznámý generátor: '{key}'. Dostupné: {list(GENERATOR_MAP.keys())}")
    generator_names.extend(GENERATOR_MAP[key])

# Deduplikace – zachování pořadí
seen = set()
generator_names = [g for g in generator_names if not (g in seen or seen.add(g))]

# Ověř dostupnost – přeskoč neimplementované
unavailable     = [n for n in generator_names if n not in AVAILABLE_GENERATORS]
generator_names = [n for n in generator_names if n in AVAILABLE_GENERATORS]
for name in unavailable:
    print(f"  ⚠  Generátor '{name}' zatím není implementován, přeskakuji.")

# dbt generátory potřebují cestu k repozitáři; pull/push lze přeskočit přes --no-git
has_dbt_generators = any(name in DBT_GENERATORS for name in generator_names)
needs_git          = has_dbt_generators and not args.no_git


# ============================================================
# Hlavní orchestrace
# ============================================================
print("=" * 60)
print("ON-PREM DB INTROSPECTION & DBT GENERATOR")
print("=" * 60)
print(f"  source_id    : {source_id}")
print(f"  source_name  : {source_name}")
print(f"  database     : {database_name}")
print(f"  schema       : {schema_name}")
print(f"  objekty      : {', '.join(object_list)}")
print(f"  generátory   : {', '.join(generator_names)}")
print("─" * 60)


# 1. Git pull (pouze pokud běží dbt generátory a není --no-git)
local_repo_path = None
if has_dbt_generators:
    if needs_git:
        print("\n[ GIT ] Připravuji repozitář...")
        from git.devops_client import pull_or_clone
        local_repo_path = pull_or_clone()
    else:
        from git.config import LOCAL_REPO_PATH
        local_repo_path = LOCAL_REPO_PATH
        print(f"\n[ GIT ] Přeskočeno (--no-git). Zapisuji přímo do: {local_repo_path}")


# 2. Načtení SourceDefinition
print("\n[ INIT ] Načítám konfiguraci zdroje...")
source_def    = load_source_definition(source_id=source_id, source_name=source_name)
source_type   = source_def["source_type_name"]
is_lowercase  = bool(source_def["is_lowercase"])
type_mappings = load_type_mappings(source_def["source_type_id"])
credentials   = get_credentials(source_def)
connector     = get_connector(source_type)

print(f"  → {source_def['source_name']} | typ: {source_type} | is_lowercase: {is_lowercase}")
print(f"  → {len(type_mappings)} mapování datových typů načteno")
print(f"  → {credentials['server']}:{credentials.get('port')}")


# 3. Společné argumenty
metadata_kwargs = dict(
    source_def    = source_def,
    connector     = connector,
    credentials   = credentials,
    database_name = database_name,
    schema_name   = schema_name,
    object_list   = object_list,
    type_mappings = type_mappings,
    is_lowercase  = is_lowercase,
)

dbt_kwargs = dict(
    source_def    = source_def,
    object_list   = object_list,
    database_name = database_name,
    schema_name   = schema_name,
    output_path   = local_repo_path or "./output",
)


# 4. Sestavení generátorů
generators       = []
object_generator = None

for name in generator_names:
    cls = AVAILABLE_GENERATORS[name]

    if name == "ObjectGenerator":
        g = cls(**metadata_kwargs)
        object_generator = g

    elif name == "ColumnGenerator":
        g = cls(**metadata_kwargs, df_objects=None)

    else:
        g = cls(**dbt_kwargs)

    generators.append(g)


# 5. Spuštění generátorů
results = []
for g in generators:
    if g.__class__.__name__ == "ColumnGenerator" and object_generator is not None:
        g.df_objects = object_generator.df_objects

    ok = g.run()
    results.append((g, ok))


# 6. Git commit + push (pouze pokud dbt generátory proběhly úspěšně)
if needs_git:
    dbt_ok = all(ok for g, ok in results if g.__class__.__name__ in DBT_GENERATORS)

    if dbt_ok:
        print("\n[ GIT ] Commitování změn...")
        from git.devops_client import commit_and_push

        commit_msg = args.commit_message or (
            f"feat: dbt modely – {source_def['source_name']} / "
            f"{schema_name} / {', '.join(object_list)} "
            f"[{date.today().isoformat()}]"
        )
        commit_and_push(commit_msg)
    else:
        print("\n⚠  Některé dbt generátory selhaly – Git push přeskočen.")


# 7. Závěrečný report
print("\n" + "=" * 60)
print("VÝSLEDKY")
print("=" * 60)
success_count = sum(1 for _, ok in results if ok)
for g, ok in results:
    status = "✓" if ok else "✗"
    print(f"  {status} {g.name}")

print(f"\nDokončeno: {success_count}/{len(results)} generátorů úspěšně.")
if success_count < len(results):
    sys.exit(1)