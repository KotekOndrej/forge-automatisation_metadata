import sys

from config import WRITE_MODES
from generators.base import BaseDbtGenerator, effective_is_primary_key
from fabric.connection import get_fabric_connection
from fabric.source_definition import is_adls

# Sentinel pro "Enter = beze změny" v promptech.
UNCHANGED = object()


class MetadataEnrichGenerator(BaseDbtGenerator):
    """
    Doplnění metadat, která introspekce nezjistí: PK u views (INFORMATION_SCHEMA
    nemá PK constrainty), inkrementální watermark sloupec a write_mode.

    Čte a zapisuje POUZE def.* registr – žádný on-prem přístup, takže funguje
    i pod --all-active jako hromadný sweep všeho nedoplněného.

    Režimy:
      - prompt (default, vyžaduje stdin TTY): u každého nekompletního objektu
        se zeptá (PK sloupce, increment sloupec, write_mode) a odpovědi zapíše
        do registru (custom_is_primary_key / increment_col / write_mode).
      - report (--no-interactive nebo bez TTY): jen vypíše, co chybí, s hotovými
        UPDATE snippety. Nikdy neblokuje – bezpečné pro automatizaci.

    Zápisy respektují ownership pattern: custom_is_primary_key vlastní uživatel/
    enrich a metadata re-run ho nikdy nepřepíše; increment_col autodetekce plní
    jen NULL, takže enrichem nastavená hodnota má přednost.
    """

    def __init__(self, source_def, object_list, database_name, schema_name,
                 interactive: bool = True, forced_write_mode: str = None):
        super().__init__(
            source_def    = source_def,
            object_list   = object_list,
            database_name = database_name,
            schema_name   = schema_name,
            output_path   = None,
        )
        tty = sys.stdin.isatty()
        if interactive and not tty:
            print("  ℹ  stdin není TTY – enrich poběží v report režimu (bez promptů).")
        self.interactive = interactive and tty
        self.forced_write_mode = forced_write_mode
        self._write_conn = None
        # Zdroje řízené složkami (ADLS/Datasphere): watermark NENÍ sloupec ve zdroji.
        # Ingest se řídí strukturou složek v ADLS a dbt model filtruje přes
        # log_pipeline_id, takže increment_col ZÁMĚRNĚ zůstává NULL a hlásit ho jako
        # chybějící by byl trvalý falešný poplach na každém objektu zdroje.
        self._folder_driven = is_adls(source_def)

    def cleanup(self):
        super().cleanup()
        if self._write_conn is not None:
            self._write_conn.close()
            self._write_conn = None

    # ────────────────────────────────────────────────────────────
    # Hlavní logika
    # ────────────────────────────────────────────────────────────

    def generate(self) -> dict:
        results = {}
        for obj_name in self.object_list:
            try:
                obj_dict, cols_df = self._load_metadata(obj_name)
            except ValueError as e:
                print(f"  ⚠  {e}")
                results[obj_name] = {"status": "skipped", "reason": str(e)}
                continue

            if not int(obj_dict.get("active_flag") or 0):
                results[obj_name] = {"status": "skipped", "reason": "active_flag=0 v ObjectDefinitions"}
                continue
            if cols_df.empty:
                results[obj_name] = {"status": "skipped", "reason": "žádné sloupce v ColumnDefinitions"}
                continue

            cols = cols_df.to_dict("records")   # ordinal_position pořadí z _load_metadata
            pk   = [self._eff_name(c) for c in cols
                    if effective_is_primary_key(c.get("custom_is_primary_key"),
                                                c.get("default_is_primary_key"))]
            inc       = obj_dict.get("increment_col")
            eff_names = {self._eff_name(c).lower() for c in cols}
            stale_inc = bool(inc) and inc.lower() not in eff_names

            # --write-mode: explicitní nastavení přes Forge místo ručního UPDATE.
            # Musí proběhnout PŘED kontrolou `needs`, jinak by u kompletního objektu
            # (typicky ADLS s PK ze sidecaru) spadl do větve "ok" a nikdy se neaplikoval.
            forced = None
            if self.forced_write_mode:
                current = obj_dict.get("write_mode") or "full"
                if current != self.forced_write_mode:
                    self._set_write_mode(int(obj_dict["object_id"]), self.forced_write_mode)
                    print(f"  ✓ {obj_name}: write_mode {current} → {self.forced_write_mode}")
                    obj_dict["write_mode"] = self.forced_write_mode
                    forced = self.forced_write_mode
                if self.forced_write_mode != "full" and not pk:
                    print(f"  ⚠  {obj_name}: write_mode='{self.forced_write_mode}' bez efektivního "
                          f"PK → dbt model se downgraduje na full. Doplň PK.")

            needs = {
                "pk":              not pk,
                "increment":       self._increment_missing(inc),
                "stale_increment": stale_inc,
            }
            if not any(needs.values()):
                results[obj_name] = {"status": "updated" if forced else "ok",
                                     "pk": pk, "increment_col": inc,
                                     "write_mode": obj_dict.get("write_mode")}
                continue

            if self.interactive:
                try:
                    results[obj_name] = self._prompt_object(obj_name, obj_dict, cols, pk, needs)
                except (KeyboardInterrupt, EOFError):
                    # Přerušení promptu: dosud zapsané objekty platí (autocommit),
                    # zbytek běhu degraduje na report režim.
                    print("\n  ℹ  Prompt přerušen – zbývající objekty jen do reportu.")
                    self.interactive = False
                    results[obj_name] = self._needs_input(obj_dict, cols, pk, needs)
            else:
                results[obj_name] = self._needs_input(obj_dict, cols, pk, needs)

        return results

    @staticmethod
    def _eff_name(col: dict) -> str:
        return col.get("custom_column_name") or col["default_column_name"]

    @staticmethod
    def _needs_input(obj_dict, cols, pk, needs) -> dict:
        return {"status": "needs_input", "needs": needs, "obj": obj_dict,
                "cols": cols, "pk": pk}

    # ────────────────────────────────────────────────────────────
    # Interaktivní prompt
    # ────────────────────────────────────────────────────────────

    def _prompt_object(self, obj_name, obj_dict, cols, current_pk, needs) -> dict:
        object_id = int(obj_dict["object_id"])
        print(f"\n  ┌─ {obj_name}  [{obj_dict.get('object_type')}]  object_id={object_id}")
        print(f"  │  write_mode={obj_dict.get('write_mode')}"
              f"  increment_col={obj_dict.get('increment_col') or '—'}"
              f"  PK={', '.join(current_pk) or '—'}")
        if needs["stale_increment"]:
            print(f"  │  ⚠  increment_col='{obj_dict.get('increment_col')}' neodpovídá "
                  f"žádnému efektivnímu sloupci (přejmenováno/smazáno ve zdroji?)")
        for i, c in enumerate(cols, 1):
            eff  = self._eff_name(c)
            typ  = c.get("custom_data_type") or c.get("default_data_type") or ""
            mark = "  [PK]" if effective_is_primary_key(c.get("custom_is_primary_key"),
                                                        c.get("default_is_primary_key")) else ""
            null = " NULL" if c.get("is_nullable") != 0 else ""
            print(f"  │  {i:>3}. {eff}  {typ}{null}{mark}")

        pk_sel = self._ask_cols(
            cols, "  │  PK sloupce (čísla/názvy oddělené čárkou | Enter=beze změny | '-'=žádný PK): ",
            multi=True,
        )
        if pk_sel is not UNCHANGED:
            for c in pk_sel:
                if c.get("is_nullable") != 0:
                    print(f"  │  ⚠  '{self._eff_name(c)}' je nullable – contract dostane "
                          f"not_null, ověř že zdroj NULLy negeneruje.")

        if self._folder_driven:
            # Watermark není sloupec ve zdroji – ptát se na něj by uživatele navádělo
            # k hodnotě, kterou stejně nikdo nečte.
            print("  │  (increment sloupec se u zdroje řízeného složkami nezadává)")
            inc_sel = UNCHANGED
        else:
            inc_sel = self._ask_cols(
                cols, "  │  Increment sloupec (číslo/název | Enter=beze změny | '-'=zrušit): ",
                multi=False,
            )

        # Když uživatel vybral increment sloupec a objekt je 'full', nabídni
        # 'increment' jako default – Enter ho rovnou převezme.
        current_mode = obj_dict.get("write_mode") or "full"
        suggested    = ("increment"
                        if (inc_sel is not UNCHANGED and inc_sel is not None and current_mode == "full")
                        else None)
        mode = self._ask_mode(current_mode, suggested)

        if pk_sel is UNCHANGED and inc_sel is UNCHANGED and mode is UNCHANGED:
            print("  └─ beze změny (přeskočeno)")
            return {"status": "skipped_by_user"}

        # Souhrn před zápisem
        new_pk  = ([self._eff_name(c) for c in pk_sel] if pk_sel is not UNCHANGED else current_pk)
        new_inc = (self._eff_name(inc_sel) if (inc_sel is not UNCHANGED and inc_sel is not None)
                   else (None if inc_sel is not UNCHANGED else obj_dict.get("increment_col")))
        new_mode = mode if mode is not UNCHANGED else current_mode
        if new_mode != "full" and not new_pk:
            print("  │  ⚠  write_mode bez efektivního PK – ingest může jet append, "
                  "ale dbt model se downgraduje na full/table, dokud PK nedoplníš.")
        print(f"  │  Souhrn: PK={', '.join(new_pk) or '—'}  increment_col={new_inc or '—'}  "
              f"write_mode={new_mode}")
        if input("  │  Zapsat do registru? [y/N]: ").strip().lower() != "y":
            print("  └─ nezapsáno (přeskočeno)")
            return {"status": "skipped_by_user"}

        self._apply(object_id, cols, pk_sel, inc_sel, mode)
        print("  └─ ✓ zapsáno do registru")
        return {"status": "updated", "pk": new_pk, "increment_col": new_inc,
                "write_mode": new_mode}

    def _ask_cols(self, cols, prompt, multi):
        """
        Výběr sloupců čísly (1-based) nebo názvy (case-insensitive match na
        effective i source name). Enter → UNCHANGED, '-' → []/None (explicitně nic).
        Chybný vstup → re-prompt.
        """
        while True:
            raw = input(prompt).strip()
            if raw == "":
                return UNCHANGED
            if raw == "-":
                return [] if multi else None

            tokens = [t.strip() for t in raw.split(",") if t.strip()]
            if not multi and len(tokens) > 1:
                print("  │    ✗ zadej jen jeden sloupec")
                continue

            picked, bad = [], []
            for t in tokens:
                col = self._match_col(cols, t)
                if col is None:
                    bad.append(t)
                else:
                    picked.append(col)
            if bad:
                print(f"  │    ✗ nenalezeno: {', '.join(bad)}")
                continue

            # dedup při zachování pořadí
            seen, out = set(), []
            for c in picked:
                cid = int(c["column_id"])
                if cid not in seen:
                    seen.add(cid)
                    out.append(c)
            return out if multi else out[0]

    def _match_col(self, cols, token):
        if token.isdigit():
            idx = int(token)
            return cols[idx - 1] if 1 <= idx <= len(cols) else None
        t = token.lower()
        for c in cols:
            if t in (self._eff_name(c).lower(),
                     (c.get("source_column_name") or "").lower(),
                     (c.get("default_column_name") or "").lower()):
                return c
        return None

    @staticmethod
    def _ask_mode(current_mode, suggested=None):
        options = "/".join(WRITE_MODES)
        if suggested:
            prompt = f"  │  write_mode ({options} | Enter={suggested}): "
        else:
            prompt = f"  │  write_mode ({options} | Enter=beze změny, teď '{current_mode}'): "
        while True:
            raw = input(prompt).strip().lower()
            if raw == "":
                return suggested if suggested else UNCHANGED
            if raw in WRITE_MODES:
                return UNCHANGED if raw == current_mode else raw
            print(f"  │    ✗ neznámý write_mode '{raw}', povolené: {options}")

    # ────────────────────────────────────────────────────────────
    # Zápis do registru
    # ────────────────────────────────────────────────────────────

    def _get_write_conn(self):
        if self._write_conn is None:
            self._write_conn = get_fabric_connection(write=True)
        return self._write_conn

    def _increment_missing(self, increment_col) -> bool:
        """
        Je chybějící `increment_col` nález? Jen u zdrojů, na které se ingest DOTAZUJE.

        `increment_col` je predikát do dotazu na zdroj (`f_S4_plan` z něj staví
        `AND <increment_col> >= '<last_modified>'`). U zdroje řízeného složkami se
        žádný dotaz nekoná – ingest bere soubory podle struktury složek a dbt model
        filtruje přes `log_pipeline_id`, nikdy přes sloupec ze zdroje. Prázdná hodnota
        je tam tedy správný stav, ne nedodělek.
        """
        return increment_col is None and not self._folder_driven

    def _set_write_mode(self, object_id: int, mode: str):
        """Samostatný zápis write_mode pro --write-mode (mimo promptový _apply)."""
        self._get_write_conn().cursor().execute(
            "UPDATE [def].[ObjectDefinitions] SET write_mode = ? WHERE object_id = ?",
            mode, object_id,
        )

    def _apply(self, object_id, cols, pk_sel, inc_sel, mode):
        cursor = self._get_write_conn().cursor()

        # PK výběr = KOMPLETNÍ efektivní PK množina objektu → minimální custom stopa:
        #   vybraný   & server PK=1 → custom = NULL  (inherit, žádná redundance)
        #   vybraný   & server PK=0 → custom = 1
        #   nevybraný & server PK=1 → custom = 0     (explicitní odebrání server PK)
        #   nevybraný & server PK=0 → custom = NULL
        if pk_sel is not UNCHANGED:
            selected_ids = {int(c["column_id"]) for c in pk_sel}
            for c in cols:
                selected  = int(c["column_id"]) in selected_ids
                server_pk = effective_is_primary_key(None, c.get("default_is_primary_key"))
                custom    = (None if server_pk else 1) if selected else (0 if server_pk else None)
                cursor.execute("""
                    UPDATE [def].[ColumnDefinitions]
                    SET custom_is_primary_key = ?, updated_at = SYSUTCDATETIME()
                    WHERE column_id = ?
                """, custom, int(c["column_id"]))

        sets, params = [], []
        if inc_sel is not UNCHANGED:
            eff = self._eff_name(inc_sel) if inc_sel is not None else None
            sets.append("increment_col = ?")
            params.append(eff)
        if mode is not UNCHANGED:
            sets.append("write_mode = ?")
            params.append(mode)
        if sets:
            cursor.execute(
                f"UPDATE [def].[ObjectDefinitions] SET {', '.join(sets)} WHERE object_id = ?",
                *params, object_id,
            )

    # ────────────────────────────────────────────────────────────
    # Report
    # ────────────────────────────────────────────────────────────

    def post_generate(self, results: dict):
        counts = {"ok": 0, "updated": 0, "skipped_by_user": 0, "needs_input": 0, "skipped": 0}
        for obj_name, info in results.items():
            counts[info["status"]] = counts.get(info["status"], 0) + 1

            if info["status"] == "skipped":
                print(f"  ⚠  {obj_name} přeskočen: {info['reason']}")
            elif info["status"] == "ok":
                print(f"  ✓ {obj_name}: kompletní (PK: {', '.join(info['pk'])}; "
                      f"increment_col={info['increment_col']}; write_mode={info['write_mode']})")
            elif info["status"] == "updated":
                print(f"  ✓ {obj_name}: zapsáno (PK: {', '.join(info['pk']) or '—'}; "
                      f"increment_col={info['increment_col'] or '—'}; write_mode={info['write_mode']})")
            elif info["status"] == "skipped_by_user":
                print(f"  ○ {obj_name}: přeskočeno uživatelem (beze změny)")
            elif info["status"] == "needs_input":
                self._print_needs_input(obj_name, info)

        if counts["needs_input"] and not self.interactive:
            print("\n  ℹ  Interaktivní doplnění: spusť z terminálu s --generators enrich "
                  "(bez --no-interactive).")

    def _print_needs_input(self, obj_name, info):
        obj   = info["obj"]
        cols  = info["cols"]
        needs = info["needs"]
        oid   = int(obj["object_id"])

        print(f"\n  ┌─ {obj_name}  [{obj.get('object_type')}]  object_id={oid}")
        if needs["pk"]:
            legend = ", ".join(f"{int(c['column_id'])}={self._eff_name(c)}" for c in cols)
            print("  │  ⚠  chybí efektivní PK – doplnění:")
            print("  │     UPDATE [def].[ColumnDefinitions] SET custom_is_primary_key = 1")
            print(f"  │     WHERE column_id IN (…);   -- {legend}")
        if needs["increment"]:
            print("  │  ⚠  chybí increment pravidlo – doplnění:")
            print(f"  │     UPDATE [def].[ObjectDefinitions] SET increment_col = '<sloupec>',")
            print(f"  │            write_mode = 'increment' WHERE object_id = {oid};")
            print(f"  │     (nebo přes Forge: --generators enrich --write-mode increment)")
        if needs["stale_increment"]:
            print(f"  │  ⚠  increment_col='{obj.get('increment_col')}' neodpovídá žádnému "
                  f"efektivnímu sloupci (přejmenováno/smazáno ve zdroji?)")
        print(f"  └{'─' * 50}")
