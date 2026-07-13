import os
from pathlib import Path
from jinja2 import Environment, FileSystemLoader

from generators.base import BaseDbtGenerator

TEMPLATES_DIR = Path(__file__).parent.parent.parent / "templates"


class DbtContractGenerator(BaseDbtGenerator):
    """
    Generuje dbt contract soubory (schema.yml) pro každý objekt.

    Struktura výstupu:
        {output_path}/models/staging_bronze/{source_short_name}/{database}/{schema}/
            stg_{table}_{database}_{schema}.yml

    Logika názvů a typů:
        effective_column_name = COALESCE(custom_column_name, default_column_name)
        effective_data_type   = COALESCE(custom_data_type,   default_data_type)
    """

    @property
    def output_filename(self) -> str:
        return "dbt_contract.yml.j2"

    def generate(self) -> dict:
        env      = Environment(loader=FileSystemLoader(str(TEMPLATES_DIR)), trim_blocks=True, lstrip_blocks=True)
        template = env.get_template("dbt_contract.yml.j2")
        results  = {}

        for obj_name in self.object_list:
            try:
                obj_dict, cols_df = self._load_metadata(obj_name)
            except ValueError as e:
                print(f"  ⚠  {e}")
                results[obj_name] = {"status": "skipped", "reason": str(e)}
                continue

            # active_flag=0 → objekt je v metadatech, ale do dbt nepočítá (model ani
            # contract negenerovat, selektory ho ignorují). Záznam v def. zůstává.
            if not int(obj_dict.get("active_flag") or 0):
                msg = "active_flag=0 v ObjectDefinitions"
                print(f"  ⚠  {obj_name}: {msg}")
                results[obj_name] = {"status": "skipped", "reason": msg}
                continue

            # Objekt existuje v def, ale nemá žádné sloupce – nemá smysl generovat contract
            # (typicky stale řádek v ObjectDefinitions po smazaném/přejmenovaném zdroji,
            # nebo objekt nenalezený v source DB v aktuálním běhu)
            if cols_df.empty:
                msg = "žádné sloupce v ColumnDefinitions – contract se negeneruje"
                print(f"  ⚠  {obj_name}: {msg}")
                results[obj_name] = {"status": "skipped", "reason": msg}
                continue

            source_short = self.source_def["short_name"].lower()
            db           = self.database_name.lower()
            schema       = self.schema_name.lower()
            table        = obj_dict["target_table_name"].lower()
            model_name   = f"stg_{table}_{db}_{schema}"

            # Připrav sloupce – COALESCE(custom, default)
            columns = []
            for _, col in cols_df.iterrows():
                effective_name = col["custom_column_name"] or col["default_column_name"]
                effective_type = col["custom_data_type"]   or col["default_data_type"]

                constraints = []
                if col.get("is_nullable") == 0:
                    constraints.append("not_null")
                if col.get("default_is_primary_key") == 1:
                    constraints.append("primary_key")

                columns.append({
                    "name":        effective_name,
                    "data_type":   effective_type,
                    "constraints": constraints,
                    "description": col.get("column_description") or "",
                })

            # Renderuj šablonu
            content = template.render(
                model_name = model_name,
                columns    = columns,
            )

            # Cílová složka
            output_dir = Path(self.output_path) / "models" / "staging_bronze" / source_short / db / schema
            output_dir.mkdir(parents=True, exist_ok=True)

            output_file = output_dir / f"{model_name}.yml"
            output_file.write_text(content, encoding="utf-8")

            results[obj_name] = {
                "status":     "generated",
                "model_name": model_name,
                "path":       str(output_file),
                "columns":    len(columns),
            }

        return results

    def post_generate(self, results: dict):
        for obj_name, info in results.items():
            if info["status"] == "skipped":
                print(f"  ⚠  {obj_name} přeskočen: {info['reason']}")
            else:
                print(f"  ✓ {info['model_name']}")
                print(f"     → {info['path']}")
                print(f"     → {info['columns']} sloupců")