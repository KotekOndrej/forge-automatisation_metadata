import yaml
from pathlib import Path

from generators.base import BaseDbtGenerator, raw_source_table_name
from fabric.source_definition import resolve_target_schema, is_adls
from utils.naming import staging_bronze_dir


class DbtSourceGenerator(BaseDbtGenerator):
    """
    Generuje _sources.yml pro fabric-dbt-bronze.

    Jeden soubor na složku (source / database / schema).

    Merge logika (žádná data se nikdy neztratí):
      - Existující tabulky ve "stejném" source bloku   → zachovány
      - Ostatní source bloky v souboru (jiný name)     → zachovány
      - Ručně přidaná pole v source bloku (freshness…) → zachována
      - Ostatní .sql modely ve složce                  → netýká se nás vůbec

    Struktura výstupu:
        {output_path}/models/staging_bronze/{source_short}/{database}/{schema}/
            _sources.yml
    """

    def generate(self) -> dict:
        # Ověření existence + sběr table names.
        # Používáme target_table_name (lowercased, sedí na Lakehouse), ne source_table_name
        # (ten nese původní case ze zdrojové DB a může se rozcházet s tím co je v LH_Raw).
        # Objekty bez sloupců v def.ColumnDefinitions se přeskakují – jejich raw tabulka
        # buď v LH_Raw neexistuje, nebo nebyla introspektovaná. Zápis do _sources.yml by
        # vytvořil fantom source bez modelu, který by ho referencoval.
        results, table_names = {}, []
        for obj_name in self.object_list:
            try:
                obj_dict, cols_df = self._load_metadata(obj_name)
            except ValueError as e:
                print(f"  ⚠  {e}")
                results[obj_name] = {"status": "skipped", "reason": str(e)}
                continue

            if cols_df.empty:
                msg = "žádné sloupce v ColumnDefinitions – source se negeneruje"
                print(f"  ⚠  {obj_name}: {msg}")
                results[obj_name] = {"status": "skipped", "reason": msg}
                continue

            table_names.append(raw_source_table_name(obj_dict, is_adls(self.source_def)))

        if not table_names:
            return results

        source_short  = self.source_def["short_name"].lower()
        db            = self.database_name.lower()
        schema        = self.schema_name.lower()
        target_schema = resolve_target_schema(self.source_def, self.database_name, self.schema_name)
        source_name   = f"lh_raw_{target_schema}"

        output_dir = staging_bronze_dir(self.output_path, source_short, db, schema)
        output_dir.mkdir(parents=True, exist_ok=True)
        output_file = output_dir / "_sources.yml"

        # Načti celý existující doc – zachovej úplně všechno
        doc = _load_yaml_doc(output_file)
        doc.setdefault("version", 2)
        doc.setdefault("sources", [])

        # Najdi náš source blok nebo ho přidej
        source_entry = next((s for s in doc["sources"] if s.get("name") == source_name), None)
        if source_entry is None:
            source_entry = {
                "name":        source_name,
                "description": f"{self.source_def['source_name']} - {self.database_name}.{self.schema_name}",
                "database":    "LH_Raw",
                "schema":      target_schema,
                "tables":      [],
            }
            doc["sources"].append(source_entry)

        # Přidej nové tabulky / přejmenuj case-mismatched existující.
        # (Lakehouse tabulky jsou lowercase; pokud yaml má 'Customer' a Lakehouse má 'customer',
        # dbt by query selhal – auto-rename to fixuje a zachová custom popisek pokud byl.)
        tables_list = source_entry.setdefault("tables", [])
        statuses    = {}
        for table in table_names:
            statuses[table] = _add_or_rename_table(tables_list, table)

        with open(output_file, "w", encoding="utf-8") as f:
            yaml.dump(doc, f, default_flow_style=False, allow_unicode=True,
                      sort_keys=False, indent=2)

        for table, status in statuses.items():
            results[table] = {
                "status":   "generated",
                "path":     str(output_file),
                "mode":     status,   # 'added', 'renamed', 'exists'
            }
        return results

    def post_generate(self, results: dict):
        generated = [(t, i) for t, i in results.items() if i["status"] == "generated"]
        skipped   = [(t, i) for t, i in results.items() if i["status"] == "skipped"]

        if generated:
            path     = generated[0][1]["path"]
            added    = [t for t, i in generated if i["mode"] == "added"]
            renamed  = [t for t, i in generated if i["mode"] == "renamed"]
            existing = [t for t, i in generated if i["mode"] == "exists"]
            print(f"  ✓ {path}")
            if added:
                print(f"     + přidáno ({len(added)}): {', '.join(added)}")
            if renamed:
                print(f"     ↻ přejmenováno na lowercase ({len(renamed)}): {', '.join(renamed)}")
            if existing:
                print(f"     ~ zachováno ({len(existing)}): {', '.join(existing)}")

        for obj_name, info in skipped:
            print(f"  ⚠  {obj_name} přeskočen: {info['reason']}")


# ────────────────────────────────────────────────────────────
# Pomocné funkce
# ────────────────────────────────────────────────────────────

def _load_yaml_doc(path: Path) -> dict:
    """Vrátí celý YAML doc ze souboru, nebo prázdný dict."""
    if not path.exists():
        return {}
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f) or {}


def _add_or_rename_table(tables_list: list, target_name: str) -> str:
    """
    Najde v tables_list entry, který se s target_name shoduje:
      - case-sensitive (exact match) → 'exists', nic nedělej
      - case-insensitive (lišící se case) → přejmenuj na target_name, zachovej
        ostatní pole (description, identifier, …) → 'renamed'
    Pokud nenajde, přidá nový minimální záznam → 'added'.
    """
    target_lower = target_name.lower()
    for entry in tables_list:
        name = entry.get("name", "")
        if not isinstance(name, str):
            continue
        if name == target_name:
            return "exists"
        if name.lower() == target_lower:
            entry["name"] = target_name
            return "renamed"

    tables_list.append({
        "name":        target_name,
        "description": f"Raw table: {target_name}",
    })
    return "added"
