import argparse
import sys
from datetime import date

from fabric.source_definition import load_source_definition, load_type_mappings, get_credentials
from connectors import get_connector
from config import get_target_config
from generators.metadata.object_generator import ObjectGenerator
from generators.metadata.column_generator import ColumnGenerator
from generators.dbt.model_generator     import DbtModelGenerator
from generators.dbt.contract_generator  import DbtContractGenerator
from generators.dbt.source_generator    import DbtSourceGenerator
from generators.dbt.project_generator   import DbtProjectGenerator
from generators.dbt.selectors_generator import DbtBronzeSelectorsGenerator
from generators.bucket.mapping_generator import BucketMappingGenerator


# ============================================================
# Registr generátorů
# ============================================================
GENERATOR_MAP = {
    "metadata":       ["ObjectGenerator", "ColumnGenerator"],
    "dbt_model":      ["DbtModelGenerator"],
    "dbt_contract":   ["DbtContractGenerator"],
    "dbt_source":     ["DbtSourceGenerator"],
    "dbt_project":    ["DbtProjectGenerator"],
    "bucket_mapping": ["BucketMappingGenerator"],
    "dbt_selectors":  ["DbtBronzeSelectorsGenerator"],
    "all":            [
        "ObjectGenerator", "ColumnGenerator",
        "BucketMappingGenerator",
        "DbtContractGenerator", "DbtSourceGenerator", "DbtModelGenerator", "DbtProjectGenerator",
        "DbtBronzeSelectorsGenerator",
    ],
}

AVAILABLE_GENERATORS = {
    "ObjectGenerator":             ObjectGenerator,
    "ColumnGenerator":             ColumnGenerator,
    "DbtModelGenerator":           DbtModelGenerator,
    "DbtContractGenerator":        DbtContractGenerator,
    "DbtSourceGenerator":          DbtSourceGenerator,
    "DbtProjectGenerator":         DbtProjectGenerator,
    "DbtBronzeSelectorsGenerator": DbtBronzeSelectorsGenerator,
    "BucketMappingGenerator":      BucketMappingGenerator,
}

DBT_GENERATORS = {
    "DbtModelGenerator", "DbtContractGenerator", "DbtSourceGenerator",
    "DbtProjectGenerator", "DbtBronzeSelectorsGenerator",
}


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
parser.add_argument("--git",             nargs="?", const="__ALL__", default=None, metavar="TARGET[,TARGET...]",
                    help="Aktivuje Git workflow: pull base branch + commit & push do feature branch + výpis PR URL. "
                         "Volitelně omezí jen na vybrané targety: --git bronze (jen bronze) / "
                         "--git bronze,silver (oba) / --git (bez hodnoty = všechny targety vybraných generátorů). "
                         "Bez tohoto flagu se zapisuje jen lokálně, žádné Git operace.")
parser.add_argument("--branch",          type=str, default=None,
                    help="Jméno feature branch pro --git. Pokud není zadáno, "
                         "vygeneruje se: dbt-gen/{source}/{db}/{schema}/{date}.")
parser.add_argument("--commit-message",  type=str, default=None,
                    help="Commit zpráva pro --git. Pokud není zadána, použije se automatický formát.")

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

# Automaticky vyhodnoť targety podle vybraných dbt generátorů.
# Každý dbt generátor má class-level atribut `target` (např. "bronze", "silver").
dbt_generator_names = [n for n in generator_names if n in DBT_GENERATORS]
required_targets    = sorted({AVAILABLE_GENERATORS[n].target for n in dbt_generator_names})
target_configs      = {t: get_target_config(t) for t in required_targets}
has_dbt_generators  = bool(dbt_generator_names)

# Git targety – z --git flag. None = no git, "__ALL__" = všechny required, jinak comma list.
git_targets: list[str] = []
if args.git is not None:
    if not has_dbt_generators:
        parser.error("--git má smysl jen pro dbt generátory. Vybrané generátory nic do dbt repa nezapisují.")
    if args.git == "__ALL__":
        git_targets = list(required_targets)
    else:
        git_targets = [t.strip() for t in args.git.split(",") if t.strip()]
        invalid = [t for t in git_targets if t not in required_targets]
        if invalid:
            parser.error(
                f"--git target(y) {invalid} nepoužívá žádný z vybraných generátorů. "
                f"Vybrané generátory cílí: {required_targets}"
            )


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
if has_dbt_generators:
    targets_str = ", ".join(f"{t} → {target_configs[t]['local_path']}" for t in required_targets)
    print(f"  targety      : {targets_str}")
    if git_targets:
        print(f"  git workflow : ANO pro {git_targets} (push do feature branch + PR URL)")
        print(f"  branch       : {args.branch or '(auto-gen po načtení source)'}")
    else:
        print(f"  git workflow : NE (jen lokální zápis)")
print("─" * 60)


# 1. Git pull – per target vybraný v --git
if git_targets:
    print("\n[ GIT ] Připravuji repozitáře (pull/clone)...")
    from git.devops_client import pull_or_clone
    for t in git_targets:
        print(f"  ── target: {t}")
        pull_or_clone(target_configs[t])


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

# Vyřeš feature branch pro --git (potřebuje source_def["short_name"])
feature_branch = None
if git_targets:
    feature_branch = args.branch or (
        f"dbt-gen/{source_def['short_name'].lower()}/{database_name.lower()}/"
        f"{schema_name.lower()}/{date.today().isoformat()}"
    )
    print(f"  → feature branch: {feature_branch}")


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

dbt_kwargs_base = dict(
    source_def    = source_def,
    object_list   = object_list,
    database_name = database_name,
    schema_name   = schema_name,
    type_mappings = type_mappings,
)


# 4. Sestavení generátorů – output_path per target z target_configs
generators       = []
object_generator = None

for name in generator_names:
    cls = AVAILABLE_GENERATORS[name]

    if name == "ObjectGenerator":
        g = cls(**metadata_kwargs)
        object_generator = g
    elif name == "ColumnGenerator":
        g = cls(**metadata_kwargs, df_objects=None)
    elif name == "BucketMappingGenerator":
        # Píše do Fabric SQL DB (load.BucketMapping), žádný dbt target, žádný output_path.
        # Nedědí z BaseDbtGenerator, takže type_mappings ho nezajímá.
        g = cls(**{k: v for k, v in dbt_kwargs_base.items() if k != "type_mappings"})
    else:
        output_path = target_configs[cls.target]["local_path"]
        g = cls(**dbt_kwargs_base, output_path=output_path)

    generators.append(g)


# 5. Spuštění generátorů
results = []
for g in generators:
    if g.__class__.__name__ == "ColumnGenerator" and object_generator is not None:
        g.df_objects = object_generator.df_objects

    ok = g.run()
    results.append((g, ok))


# 6. Git commit + push – per target vybraný v --git, jen pokud generátory daného targetu uspěly
if git_targets:
    from git.devops_client import commit_and_push

    default_commit_msg = (
        f"feat: dbt artefakty – {source_def['source_name']} / "
        f"{schema_name} / {', '.join(object_list)} "
        f"[{date.today().isoformat()}]"
    )
    commit_msg = args.commit_message or default_commit_msg

    for t in git_targets:
        target_dbt_ok = all(
            ok for g, ok in results
            if g.__class__.__name__ in DBT_GENERATORS and g.__class__.target == t
        )
        if not target_dbt_ok:
            print(f"\n⚠  Generátory pro target '{t}' selhaly – push přeskočen.")
            continue
        print(f"\n[ GIT ] Push target '{t}'...")
        commit_and_push(target_configs[t], feature_branch, commit_msg)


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
