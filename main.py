import argparse
import sys
from datetime import date

from fabric.source_definition import load_source_definition, load_type_mappings, get_credentials, is_lakehouse, is_adls
from connectors import get_connector, LakehouseRawConnector
from connectors.adls import AdlsConnector
from config import get_target_config, WRITE_MODES
from generators.metadata.object_generator import ObjectGenerator
from generators.metadata.column_generator import ColumnGenerator
from generators.metadata.enrich_generator import MetadataEnrichGenerator
from generators.dbt.model_generator     import DbtModelGenerator
from generators.dbt.contract_generator  import DbtContractGenerator
from generators.dbt.source_generator    import DbtSourceGenerator
from generators.dbt.project_generator   import DbtProjectGenerator
from generators.dbt.selectors_generator import DbtBronzeSelectorsGenerator
from generators.bucket.mapping_generator import BucketMappingGenerator
from generators.bucket.ensure_generator  import BucketEnsureGenerator
from generators.metadata.increment_config_generator import IncrementConfigGenerator
from fabric.active_objects             import load_active_object_groups


# ============================================================
# Registr generátorů
# ============================================================
GENERATOR_MAP = {
    "metadata":       ["ObjectGenerator", "ColumnGenerator", "MetadataEnrichGenerator"],
    "enrich":         ["MetadataEnrichGenerator"],
    "increment_config": ["IncrementConfigGenerator"],
    "dbt_model":      ["DbtModelGenerator"],
    "dbt_contract":   ["DbtContractGenerator"],
    "dbt_source":     ["DbtSourceGenerator"],
    "dbt_project":    ["DbtProjectGenerator"],
    "bucket_ensure":  ["BucketEnsureGenerator"],
    "bucket_mapping": ["BucketMappingGenerator"],
    "dbt_selectors":  ["DbtBronzeSelectorsGenerator"],
    "all":            [
        "ObjectGenerator", "ColumnGenerator", "MetadataEnrichGenerator",
        "BucketEnsureGenerator",
        "BucketMappingGenerator",
        "DbtContractGenerator", "DbtSourceGenerator", "DbtModelGenerator", "DbtProjectGenerator",
        "DbtBronzeSelectorsGenerator",
    ],
}

AVAILABLE_GENERATORS = {
    "ObjectGenerator":             ObjectGenerator,
    "ColumnGenerator":             ColumnGenerator,
    "MetadataEnrichGenerator":     MetadataEnrichGenerator,
    "DbtModelGenerator":           DbtModelGenerator,
    "DbtContractGenerator":        DbtContractGenerator,
    "DbtSourceGenerator":          DbtSourceGenerator,
    "DbtProjectGenerator":         DbtProjectGenerator,
    "DbtBronzeSelectorsGenerator": DbtBronzeSelectorsGenerator,
    "BucketMappingGenerator":      BucketMappingGenerator,
    "BucketEnsureGenerator":       BucketEnsureGenerator,
    "IncrementConfigGenerator":    IncrementConfigGenerator,
}

DBT_GENERATORS = {
    "DbtModelGenerator", "DbtContractGenerator", "DbtSourceGenerator",
    "DbtProjectGenerator", "DbtBronzeSelectorsGenerator",
}

# Metadata generátory čtou on-prem DB a UPSERTují do def.*. --all-active je vědomě
# přeskakuje (regenerace dbt artefaktů, ne metadata refresh).
METADATA_GENERATORS = {"ObjectGenerator", "ColumnGenerator"}


# ============================================================
# CLI
# ============================================================
parser = argparse.ArgumentParser(description="On-Prem DB Introspection & dbt Generator")

parser.add_argument("--source-id",       type=int, default=None, help="ID zdroje z SourceDefinitions")
parser.add_argument("--source-name",     type=str, default=None, help="Název zdroje z SourceDefinitions")
parser.add_argument("--database",        type=str, default=None,
                    help="Název databáze na zdroji (povinný bez --all-active; s --all-active wildcard).")
parser.add_argument("--schema",          type=str, default=None,
                    help="Název schématu (default: 'dbo' bez --all-active; s --all-active wildcard).")
parser.add_argument("--objects",         type=str, default=None,
                    help="Objekty oddělené čárkou: Customer,Order (povinné bez --all-active).")
parser.add_argument("--all-active",      action="store_true",
                    help="Místo --objects vezmi všechny aktivní objekty (active_flag=1) z def.ObjectDefinitions "
                         "v scope --source-id + volitelně --database + --schema. Nelze kombinovat s --objects ani --git. "
                         "Metadata generátory (ObjectGenerator/ColumnGenerator) se přeskočí.")
parser.add_argument("--generators",      type=str, default="metadata",
                    help=f"Generátory k spuštění (default: metadata). Dostupné: {list(GENERATOR_MAP.keys())}")
parser.add_argument("--no-interactive",  action="store_true",
                    help="Enrich generátor se neptá – jen vypíše report s UPDATE snippety. "
                         "Bez TTY (pipe, plánovaný task) platí automaticky.")
parser.add_argument("--write-mode",      type=str, choices=WRITE_MODES, default=None,
                    help="Nastaví write_mode na objektech ve scope (enrich generátor) – "
                         "alternativa k ručnímu UPDATE v def.ObjectDefinitions. "
                         "Funguje i s --no-interactive a i na objektech, kterým jinak nic "
                         f"nechybí. Povolené: {', '.join(WRITE_MODES)}.")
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

# --objects a --all-active nelze kombinovat. Požadavek "aspoň jedno" (resp. povinné
# --database/--objects u klasického režimu) se vynucuje AŽ po načtení source_def –
# API/Lakehouse zdroje berou scope z connection_json.endpoints a --objects nemají.
if args.objects and args.all_active:
    parser.error("--objects a --all-active nelze kombinovat.")

source_id     = args.source_id
source_name   = args.source_name
database_name = args.database
schema_name   = args.schema
object_list   = [o.strip() for o in args.objects.split(",") if o.strip()] if args.objects else []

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

# --all-active přeskakuje metadata generátory (on-prem introspekce + UPSERT do def.*
# by ve smyčce po (db, schema) jen překážela). Pro metadata refresh slouží klasický
# režim s --objects.
if args.all_active:
    # --all-active je regenerace dbt artefaktů: přeskoč metadata generátory (on-prem
    # introspekce) i BucketEnsureGenerator (zakládání bucketů je interaktivní a patří
    # do klasického režimu s --objects, ne do hromadné regenerace).
    all_active_skip  = METADATA_GENERATORS | {"BucketEnsureGenerator"}
    skipped          = [n for n in generator_names if n in all_active_skip]
    if skipped:
        print(f"  ⚠  --all-active vynechává: {', '.join(skipped)}")
        print(f"     (metadata refresh i zakládání bucketů dělej klasickým režimem s --objects)")
    generator_names = [n for n in generator_names if n not in all_active_skip]

if not generator_names:
    parser.error("Po filtraci nezbyly žádné generátory ke spuštění.")

# Automaticky vyhodnoť targety podle vybraných dbt generátorů.
# Každý dbt generátor má class-level atribut `target` (např. "bronze", "silver").
dbt_generator_names = [n for n in generator_names if n in DBT_GENERATORS]
required_targets    = sorted({AVAILABLE_GENERATORS[n].target for n in dbt_generator_names})
target_configs      = {t: get_target_config(t) for t in required_targets}
has_dbt_generators  = bool(dbt_generator_names)

# Git targety – z --git flag. None = no git, "__ALL__" = všechny required, jinak comma list.
git_targets: list[str] = []
if args.git is not None:
    if args.all_active:
        parser.error(
            "--all-active a --git nelze kombinovat. --all-active dělá lokální regeneraci napříč "
            "více (db, schema); pro cílený git push použij --objects."
        )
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

# 1. Načtení SourceDefinition (potřebujeme ho k rozlišení SQL vs API/Lakehouse scope)
print("\n[ INIT ] Načítám konfiguraci zdroje...")
source_def    = load_source_definition(source_id=source_id, source_name=source_name)
source_type   = source_def["source_type_name"]
is_lowercase  = bool(source_def["is_lowercase"])
type_mappings = load_type_mappings(source_def["source_type_id"])
credentials   = get_credentials(source_def)
lakehouse     = is_lakehouse(source_def)
adls          = is_adls(source_def)
connector     = (AdlsConnector()          if adls
                 else LakehouseRawConnector() if lakehouse
                 else get_connector(source_type))

# Scope (database/schema/objekty): SQL a ADLS berou z CLI, API/Lakehouse z connection_json.
if lakehouse:
    if args.all_active:
        parser.error("--all-active není podporováno pro API/Lakehouse zdroje "
                     "(scope se bere z connection_json.endpoints).")
    if args.objects or args.database or args.schema:
        print("  ℹ  API/Lakehouse zdroj: --database/--schema/--objects se ignorují — "
              "scope (db, schema, objekty) se bere z connection_json.")
    object_list   = list(credentials.get("endpoints") or [])
    database_name = credentials.get("lakehouse_database")
    schema_name   = credentials.get("lakehouse_schema")
    if not object_list:
        parser.error("API/Lakehouse zdroj nemá v connection_json vyplněné 'endpoints'.")
    if not database_name or not schema_name:
        parser.error("API/Lakehouse zdroj potřebuje v connection_json 'lakehouse_database' a 'lakehouse_schema'.")
elif adls:
    # ADLS2 (SAP S4/Datasphere): scope z CLI, metadata-driven jako DW/API —
    # --database = SAP systém (qs4), --schema = klient (c_300), --objects = zdrojové
    # 3LT_ názvy. Složka/schéma vypadnou genericky (s4/qs4/c_300, s4_qs4_c_300);
    # ADLS blob root '{system}_{client}' (qs4_300) skládá konektor. connection_json
    # drží jen připojení (public), SPN přes key_vault_secrets_json.
    if args.all_active:
        parser.error("--all-active není podporováno pro ADLS zdroje.")
    if not database_name:
        parser.error("--database je povinný pro ADLS zdroj (SAP systém, např. qs4).")
    if not schema_name:
        parser.error("--schema je povinný pro ADLS zdroj (klient, např. c_300).")
    if not object_list:
        parser.error("--objects je povinný pro ADLS zdroj (např. 3LT_BUSINESS_PARTNER).")
else:
    # Klasický SQL režim: teď vynutit požadavky (odložené z fáze parsování argů).
    if not args.all_active:
        if not database_name:
            parser.error("--database je povinný bez --all-active.")
        if schema_name is None:
            schema_name = "dbo"
        if not object_list:
            parser.error("Zadej buď --objects (klasický režim), nebo --all-active (regenerace z def.ObjectDefinitions).")

print(f"  → {source_def['source_name']} | typ: {source_type} | "
      f"format: {source_def.get('format_type') or 'SQL'} | is_lowercase: {is_lowercase}")
print(f"  → {len(type_mappings)} mapování datových typů načteno")
if lakehouse:
    print(f"  → Lakehouse: {credentials.get('sql_endpoint')} / {credentials.get('lakehouse_database')}")
else:
    print(f"  → {credentials.get('server')}:{credentials.get('port')}")


# 2. Banner
print("=" * 60)
print("ON-PREM DB INTROSPECTION & DBT GENERATOR")
print("=" * 60)
print(f"  source_id    : {source_id}")
print(f"  source_name  : {source_name}")
print(f"  database     : {database_name if database_name else '*  (--all-active wildcard)'}")
print(f"  schema       : {schema_name   if schema_name   else '*  (--all-active wildcard)'}")
if args.all_active:
    print(f"  objekty      : --all-active (načtou se z def.ObjectDefinitions po INIT)")
else:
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


# 3. Git pull – per target vybraný v --git
if git_targets:
    print("\n[ GIT ] Připravuji repozitáře (pull/clone)...")
    from git.devops_client import pull_or_clone
    for t in git_targets:
        print(f"  ── target: {t}")
        pull_or_clone(target_configs[t])

# Vyřeš feature branch pro --git (potřebuje source_def["short_name"]).
# Git je v --all-active zakázán, takže database_name/schema_name jsou v této větvi zaručené.
feature_branch = None
if git_targets:
    feature_branch = args.branch or (
        f"dbt-gen/{source_def['short_name'].lower()}/{database_name.lower()}/"
        f"{schema_name.lower()}/{date.today().isoformat()}"
    )
    print(f"  → feature branch: {feature_branch}")


# 3. Rozšíření scope pro --all-active.
# V klasickém režimu je `groups` jednoprvkový list z CLI argů; v --all-active
# se naplní distinct (db, schema) trojkami z def.ObjectDefinitions. Per group
# se vytvoří vlastní instance generátorů, výsledky se akumulují do `results`.
if args.all_active:
    groups = load_active_object_groups(
        source_id = source_def["source_definitions_id"],
        database  = database_name,
        schema    = schema_name,
    )
    if not groups:
        scope_desc = f"source={source_def['source_name']}"
        if database_name: scope_desc += f", db={database_name}"
        if schema_name:   scope_desc += f", schema={schema_name}"
        print(f"\n  ℹ  Žádné aktivní objekty pro scope ({scope_desc}). Nic ke spuštění.")
        sys.exit(0)

    total_objects = sum(len(tbls) for _, _, tbls in groups)
    print(f"\n  → --all-active scope: {len(groups)} skupin (db, schema), celkem {total_objects} objektů")
    for db, sch, tbls in groups:
        print(f"     • {db}.{sch}: {len(tbls)} objektů")
else:
    groups = [(database_name, schema_name, object_list)]


# 4. Smyčka přes (db, schema) skupiny: sestavení a spuštění generátorů.
# V klasickém režimu má smyčka jednu iteraci – shodné chování jako dříve.
results = []
for group_db, group_schema, group_objects in groups:
    if len(groups) > 1:
        print("\n" + "─" * 60)
        print(f"  ▶ Skupina: {group_db}.{group_schema}  ({len(group_objects)} objektů)")
        print("─" * 60)

    metadata_kwargs = dict(
        source_def    = source_def,
        connector     = connector,
        credentials   = credentials,
        database_name = group_db,
        schema_name   = group_schema,
        object_list   = group_objects,
        type_mappings = type_mappings,
        is_lowercase  = is_lowercase,
    )

    dbt_kwargs_base = dict(
        source_def    = source_def,
        object_list   = group_objects,
        database_name = group_db,
        schema_name   = group_schema,
        type_mappings = type_mappings,
    )

    # Sestavení generátorů – output_path per target z target_configs
    group_generators = []
    object_generator = None

    for name in generator_names:
        cls = AVAILABLE_GENERATORS[name]

        if name == "ObjectGenerator":
            g = cls(**metadata_kwargs)
            object_generator = g
        elif name == "ColumnGenerator":
            g = cls(**metadata_kwargs, df_objects=None)
        elif name == "MetadataEnrichGenerator":
            # Registry-only (čte/píše jen def.*) – žádný on-prem konektor,
            # žádný dbt target. Prompt default, --no-interactive/non-TTY → report.
            g = cls(
                source_def    = source_def,
                object_list   = group_objects,
                database_name = group_db,
                schema_name   = group_schema,
                interactive   = not args.no_interactive,
                forced_write_mode = args.write_mode,
            )
        elif name == "BucketEnsureGenerator":
            # Interaktivní založení bucketu. Píše do def.BucketInfo (Fabric SQL), žádný
            # dbt target. V --all-active read-only (allow_create=False).
            g = cls(
                source_def    = source_def,
                database_name = group_db,
                schema_name   = group_schema,
                allow_create  = not args.all_active,
            )
        elif name == "IncrementConfigGenerator":
            # Interaktivní konfigurace write_mode, PK, increment_col a increment_definitions_id.
            # Píše do def.ObjectDefinitions a def.ColumnDefinitions, žádný dbt target.
            g = cls(
                source_def    = source_def,
                database_name = group_db,
                schema_name   = group_schema,
                object_list   = group_objects,
            )
        elif name == "BucketMappingGenerator":
            # Píše do Fabric SQL DB (load.BucketMapping), žádný dbt target, žádný output_path.
            # Nedědí z BaseDbtGenerator, takže type_mappings ho nezajímá.
            g = cls(**{k: v for k, v in dbt_kwargs_base.items() if k != "type_mappings"})
        else:
            output_path = target_configs[cls.target]["local_path"]
            g = cls(**dbt_kwargs_base, output_path=output_path)

        group_generators.append(g)

    # Spuštění generátorů v rámci skupiny
    for g in group_generators:
        if g.__class__.__name__ == "ColumnGenerator" and object_generator is not None:
            g.df_objects = object_generator.df_objects

        ok = g.run()
        results.append((g, ok))


# 5. Git commit + push – per target vybraný v --git, jen pokud generátory daného targetu uspěly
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


# 6. Závěrečný report
print("\n" + "=" * 60)
print("VÝSLEDKY")
print("=" * 60)
success_count = sum(1 for _, ok in results if ok)

if len(groups) > 1:
    # Multi-group: agreguj per třída napříč skupinami
    from collections import Counter
    class_total   = Counter()
    class_success = Counter()
    for g, ok in results:
        class_total[g.__class__.__name__]   += 1
        if ok:
            class_success[g.__class__.__name__] += 1
    for name in class_total:
        status = "✓" if class_success[name] == class_total[name] else "✗"
        print(f"  {status} {name}: {class_success[name]}/{class_total[name]} skupin OK")
else:
    for g, ok in results:
        status = "✓" if ok else "✗"
        print(f"  {status} {g.name}")

if len(groups) > 1:
    print(f"\nDokončeno: {success_count}/{len(results)} běhů úspěšně ({len(groups)} skupin).")
else:
    print(f"\nDokončeno: {success_count}/{len(results)} generátorů úspěšně.")
if success_count < len(results):
    sys.exit(1)
