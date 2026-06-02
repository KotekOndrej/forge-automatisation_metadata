from pathlib import Path
from ruamel.yaml import YAML

from generators.base import BaseDbtGenerator

# Složky pod staging_bronze/, které se nemají zpracovávat
EXCLUDED_FOLDERS = {"example"}


class DbtProjectGenerator(BaseDbtGenerator):
    """
    Aktualizuje dbt_project.yml o +schema záznamy pro nová staging_bronze schémata.

    Pro každou složku models/staging_bronze/{source}/{db}/{schema}/ na disku
    se zajistí, že v dbt_project.yml existuje odpovídající +schema záznam:

        models.fabric_dbt_bronze.staging_bronze.{source}.{db}.{schema}.+schema
            = {source}_{db}_{schema}  (lowercase)

    Pravidla:
      - Existující záznamy se neodstraňují
      - Komentáře, blank lines, quote styly a klíčové pořadí zůstanou zachovány (ruamel.yaml)
      - Případné case-mismatched klíče (L01_stage v yamlu vs. l01_stage na disku)
        se přejmenují aby seděly složce na disku – dbt je case-sensitive
      - Složky v EXCLUDED_FOLDERS se ignorují (example)
      - Pokud dbt_project.yml nemá změny, nezapisuje se vůbec
    """

    @property
    def output_filename(self) -> str:
        return "dbt_project.yml"

    def validate(self):
        # Generátor nepoužívá object_list / database / schema, pouze output_path
        pass

    def generate(self) -> dict:
        project_file = Path(self.output_path) / "dbt_project.yml"
        if not project_file.exists():
            raise FileNotFoundError(f"dbt_project.yml nenalezen: {project_file}")

        yaml = YAML()
        yaml.preserve_quotes = True
        yaml.indent(mapping=2, sequence=4, offset=2)
        yaml.width = 4096  # ať se dlouhé hodnoty nelámou

        with open(project_file, "r", encoding="utf-8") as f:
            doc = yaml.load(f)

        try:
            staging = doc["models"]["fabric_dbt_bronze"]["staging_bronze"]
        except (KeyError, TypeError) as e:
            raise ValueError(
                f"dbt_project.yml nemá očekávanou strukturu "
                f"models.fabric_dbt_bronze.staging_bronze: {e}"
            )

        staging_dir = Path(self.output_path) / "models" / "staging_bronze"
        if not staging_dir.exists():
            return {"added": [], "existed": [], "path": str(project_file)}

        added, existed, renamed = [], [], []
        for source_dir in sorted(p for p in staging_dir.iterdir() if p.is_dir()):
            if source_dir.name in EXCLUDED_FOLDERS:
                continue
            for db_dir in sorted(p for p in source_dir.iterdir() if p.is_dir()):
                for schema_dir in sorted(p for p in db_dir.iterdir() if p.is_dir()):
                    src = source_dir.name
                    db  = db_dir.name
                    sch = schema_dir.name
                    expected_schema = f"{src}_{db}_{sch}".lower()
                    path_label      = f"{src}/{db}/{sch}"

                    status, renames = _ensure_schema_entry(staging, src, db, sch, expected_schema)
                    (added if status == "added" else existed).append((path_label, expected_schema))
                    renamed.extend(renames)

        if added or renamed:
            with open(project_file, "w", encoding="utf-8") as f:
                yaml.dump(doc, f)

        return {"added": added, "existed": existed, "renamed": renamed, "path": str(project_file)}

    def post_generate(self, result: dict):
        added   = result.get("added", [])
        existed = result.get("existed", [])
        renamed = result.get("renamed", [])

        print(f"  ✓ {result['path']}")
        if renamed:
            print(f"     ↻ přejmenováno ({len(renamed)} klíčů kvůli case-mismatch se složkou):")
            for old_k, new_k in renamed:
                print(f"        {old_k} → {new_k}")
        if added:
            for path_label, schema in added:
                print(f"     + {path_label} → +schema: {schema}")
            if existed:
                print(f"     ~ {len(existed)} schémat už existovalo")
        elif not renamed:
            print(f"     beze změn – všech {len(existed)} schémat už bylo nakonfigurováno")


# ────────────────────────────────────────────────────────────
# Pomocné funkce
# ────────────────────────────────────────────────────────────

def _ensure_schema_entry(root, source_key: str, db_key: str, schema_key: str,
                         expected_schema: str) -> tuple[str, list]:
    """
    Naviguje source → db → schema a nastaví +schema pokud chybí.

    Pokud na cestě narazí na klíč co se case-insensitively shoduje s hledaným
    klíčem, ale liší se case'em (např. L01_stage v yamlu vs. l01_stage na disku),
    přejmenuje ho – dbt je case-sensitive a config musí matchovat název složky.

    Vrací (status, renames) kde:
      - status: 'added' nebo 'exists'
      - renames: list [(old_key, new_key), ...] případných přejmenování
    """
    renames = []

    src_node = _navigate_or_create(root, source_key, renames)
    db_node  = _navigate_or_create(src_node, db_key, renames)
    sch_node = _navigate_or_create(db_node, schema_key, renames)

    if "+schema" in sch_node:
        return "exists", renames
    sch_node["+schema"] = expected_schema
    return "added", renames


def _navigate_or_create(node, target_key: str, renames: list):
    """
    Vrátí child node pro target_key. Pokud existuje case-mismatched verze
    (např. 'L01_stage' když hledáme 'l01_stage'), přejmenuje ji na target_key
    a do `renames` zapíše (old_key, target_key).
    """
    _rename_case_mismatch(node, target_key, renames)
    return node.setdefault(target_key, _new_map(node))


def _rename_case_mismatch(node, target_key: str, renames: list) -> None:
    """
    Pokud node obsahuje klíč shodný s target_key case-insensitively ale s jiným
    case'em, přejmenuje ho na target_key (zachová pořadí v ruamel.yaml CommentedMap).
    """
    if not hasattr(node, "keys"):
        return
    target_lower = target_key.lower()
    for existing in list(node.keys()):
        if not isinstance(existing, str):
            continue
        if existing == target_key:
            return  # už máme přesný match, nic nedělej
        if existing.lower() == target_lower:
            # Přejmenuj zachováním pozice (insert na původní index)
            value = node[existing]
            if hasattr(node, "insert"):
                idx = list(node.keys()).index(existing)
                del node[existing]
                node.insert(idx, target_key, value)
            else:
                # Plain dict – Python 3.7+ zachovává insertion order, rebuild
                items = list(node.items())
                node.clear()
                for k, v in items:
                    node[target_key if k == existing else k] = v
            renames.append((existing, target_key))
            return


def _new_map(template_node):
    """Vrátí nový prázdný dict stejného typu jako template_node (CommentedMap z ruamel.yaml)."""
    return type(template_node)()
