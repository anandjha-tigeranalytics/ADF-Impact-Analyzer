# analyzer.py
import json
import logging
import re
from pathlib import Path
from typing import List, Dict, Any, Optional
import pandas as pd
from .utils import extract_table_names_from_sql, extract_column_names_from_sql

logger = logging.getLogger(__name__)

class ADFImpactAnalyzer:
    """
    Analyzer that reads pipeline/, dataset/, trigger/ folders and emits clean flattened CSV + JSON output.
    Output columns:
    pipeline, activity, role, dataset, activityType, sql, tables, columns,
    dataset_file, note, Parameter, Triggers, Values.Info
    """

    def __init__(self, root: Path):
        self.root = Path(root)
        if not self.root.exists():
            raise FileNotFoundError(f"Root path {root} does not exist")
        self.pipeline_dir = self.root / "pipeline"
        self.dataset_dir = self.root / "dataset"
        self.trigger_dir = self.root / "trigger"
        self.triggers_map: Dict[str, List[Dict[str, Any]]] = {}
        self.datasets: Dict[str, Dict[str, Any]] = {}

    # -------------------------------------------------------------------------
    def run(self, output_json: str = "results_full_output.json", output_csv: str = "results_full_output.xlsx"):
        results: List[Dict[str, Any]] = []

        if self.trigger_dir.is_dir():
            self._index_triggers()
        if self.dataset_dir.is_dir():
            self._index_datasets()

        if self.pipeline_dir.is_dir():
            for p in sorted(self.pipeline_dir.rglob("*.json")):
                try:
                    results.extend(self._analyze_pipeline_file(p) or [])
                except Exception as e:
                    logger.warning(f"⚠️ Failed analyzing {p.name}: {e}")

        self._export_results(results, output_json, output_csv)
        return results

    # -------------------------------------------------------------------------
    def _clean_name(self, text: str) -> str:
        """Remove ADF concat junk, underscores, spaces"""
        if not text:
            return ""
        text = re.sub(r'_?concat_parameters__factoryName_+|_+$', '', text)
        text = re.sub(r'_+', '_', text).strip('_')
        text = re.sub(r'\s+', ' ', text).strip()
        return text

    # -------------------------------------------------------------------------
    def _export_results(self, results: List[Dict[str, Any]], json_path: str, xlsx_path: str):
        """Exports both JSON and Excel/CSV with flattened Trigger + Parameter details"""
        json_path = Path(json_path)
        xlsx_path = Path(xlsx_path)

        # 🔹 Save detailed JSON
        with open(json_path, "w", encoding="utf-8") as f:
            json.dump(results, f, indent=2, ensure_ascii=False)

        # 🔹 Flatten for Excel
        flattened = []
        for r in results:
            sql_val = str(r.get("sql", "")).replace("\n", " ").replace("\r", " ").strip()
            if len(sql_val) > 300:
                sql_val = sql_val[:100] + " ..."

            # -- Parameter field (expand into readable key=value)
            param_field = r.get("Parameter", [])
            if isinstance(param_field, dict):
                param_readable = "; ".join([f"{k}={v}" for k, v in param_field.items()])
            elif isinstance(param_field, list):
                param_readable = ", ".join(param_field)
            else:
                param_readable = str(param_field)

            # -- Trigger field (expand into readable trigger info)
            trigger_entries = []
            for t in r.get("Triggers", []):
                if isinstance(t, dict):
                    trigger_entries.append(
                        f"{t.get('triggerName', '')} ({t.get('triggerType', '')}) : {t.get('triggerParameters', '')}"
                    )
                elif isinstance(t, str):
                    trigger_entries.append(t)
            trigger_readable = " | ".join(trigger_entries) if trigger_entries else "No Triggers"

            flat = {
                "pipeline": self._clean_name(r.get("pipeline", "")).title(),
                "activity": self._clean_name(r.get("activity", "")).title(),
                "role": r.get("role", "").strip(),
                "dataset": self._clean_name(r.get("dataset", "")),
                "activityType": r.get("activityType", ""),
                "sql": sql_val,
                "tables": ", ".join(sorted(set(r.get("tables_in_sql", r.get("tables", []))))),
                "columns": ", ".join(sorted(set(r.get("columns_in_sql", r.get("columns", []))))),
                "dataset_file": r.get("dataset", ""),
                "note": "",
                "Parameter": param_readable or "No Parameters",
                "Triggers": trigger_readable,
                "Values.Info": ""
            }

            # -- Values field cleanup
            vals = r.get("Values", {})
            if isinstance(vals, dict):
                if "Info" in vals:
                    flat["Values.Info"] = vals["Info"]
                elif vals:
                    flat["Values.Info"] = "; ".join([f"{k}={v}" for k, v in vals.items()])
                else:
                    flat["Values.Info"] = "No Values"
            else:
                flat["Values.Info"] = "No Values"

            # -- Add Note
            if flat["sql"]:
                flat["note"] = "Has SQL"
            elif "Dataset file missing" in flat["Values.Info"]:
                flat["note"] = "Dataset Missing"
            elif flat["activityType"].lower() == "copy":
                flat["note"] = "Copy Activity"
            elif flat["activityType"].lower() == "n/a":
                flat["note"] = "No Activity"
            else:
                flat["note"] = "OK"

            flattened.append(flat)

        df = pd.DataFrame(flattened)

        # 🔹 Save Excel with readable Trigger + Parameter columns
        with pd.ExcelWriter(xlsx_path, engine="xlsxwriter") as writer:
            df.to_excel(writer, sheet_name="Results", index=False)
        print(f"✅ JSON saved at: {json_path}")
        print(f"✅ Excel saved at: {xlsx_path}")

    # -------------------------------------------------------------------------
    def _index_triggers(self):
        """Index triggers and extract trigger name, type, and parameters"""
        for f in sorted(self.trigger_dir.rglob("*.json")):
            try:
                d = json.loads(f.read_text(encoding="utf8"))
                props = d.get("properties", d)

                trigger_type = props.get("type", "UnknownTrigger")
                trigger_name = props.get("name", f.stem)

                # Case 1: Triggers with multiple pipelines
                if "pipelines" in props:
                    for p in props["pipelines"]:
                        ref = p.get("pipelineReference", {}).get("referenceName")
                        params = p.get("parameters", {})
                        if ref:
                            param_str = "; ".join([f"{k}={v}" for k, v in params.items()]) if params else "No Parameters"
                            self.triggers_map.setdefault(ref, []).append({
                                "triggerFile": f.name,
                                "triggerName": trigger_name,
                                "triggerType": trigger_type,
                                "triggerParameters": param_str,
                                "triggerProperties": props
                            })

                # Case 2: Single pipelineReference
                elif "pipelineReference" in props:
                    ref = props.get("pipelineReference", {}).get("referenceName")
                    params = props.get("parameters", {})
                    if ref:
                        param_str = "; ".join([f"{k}={v}" for k, v in params.items()]) if params else "No Parameters"
                        self.triggers_map.setdefault(ref, []).append({
                            "triggerFile": f.name,
                            "triggerName": trigger_name,
                            "triggerType": trigger_type,
                            "triggerParameters": param_str,
                            "triggerProperties": props
                        })

                # Case 3: Embedded Triggers (inside dataset JSON)
                elif "Triggers" in d:
                    for t in d["Triggers"]:
                        props2 = t.get("triggerProperties", {})
                        ref_list = [
                            p.get("pipelineReference", {}).get("referenceName")
                            for p in props2.get("pipelines", [])
                            if isinstance(p, dict)
                        ]
                        params_combined = []
                        for p in props2.get("pipelines", []):
                            for k, v in p.get("parameters", {}).items():
                                params_combined.append(f"{k}={v}")
                        param_str = "; ".join(params_combined) if params_combined else "No Parameters"

                        for ref in ref_list:
                            if ref:
                                self.triggers_map.setdefault(ref, []).append({
                                    "triggerFile": t.get("triggerFile", f.name),
                                    "triggerName": props2.get("name", "UnknownTrigger"),
                                    "triggerType": props2.get("type", "UnknownTrigger"),
                                    "triggerParameters": param_str,
                                    "triggerProperties": props2
                                })

            except Exception as e:
                logger.debug(f"⚠️ Failed trigger load {f}: {e}")

    # -------------------------------------------------------------------------
    def _index_datasets(self):
        self.datasets = {}
        for f in sorted(self.dataset_dir.rglob("*.json")):
            try:
                d = json.loads(f.read_text(encoding="utf8"))
                name = d.get("name") or f.stem
                self.datasets[name] = d
            except Exception as e:
                logger.debug(f"Failed dataset {f}: {e}")

    # -------------------------------------------------------------------------
    def _analyze_pipeline_file(self, path: Path) -> List[Dict[str, Any]]:
        data = json.loads(path.read_text(encoding="utf8"))
        props = data.get("properties", data)
        activities = props.get("activities", [])
        params = props.get("parameters", {}) or {}

        raw_name = str(data.get("name", path.stem))
        # pipeline_name = self._clean_name(raw_name)

        # Include Parameters with readable key=value
        param_dict = {}
        param_readable = []
        if isinstance(params, dict):
            for k, v in params.items():
                if isinstance(v, dict) and "defaultValue" in v:
                    val = v["defaultValue"]
                else:
                    val = v if isinstance(v, (str, int)) else "None"
                param_dict[k] = val
                param_readable.append(f"{k}={val}")
        else:
            param_readable = ["No Parameters"]

        pipeline_triggers = self.triggers_map.get(raw_name, [])

        records: List[Dict[str, Any]] = []
        for act in activities:
            name = act.get("name", "UnknownActivity")
            act_type = act.get("type", "UnknownType")

            base_record = {
                "pipeline": raw_name,
                "activity": name,
                "activityType": act_type,
                "Parameter": param_dict or {"Info": "No Parameters"},
                "Values": {},
                "Triggers": pipeline_triggers if pipeline_triggers else ["No Triggers Found"]
            }

            if act_type == "Copy":
                for inp in act.get("inputs", []) or []:
                    self._record_dataset_reference(records, raw_name, name, act_type, "input", inp, params, base_record)
                for outp in act.get("outputs", []) or []:
                    self._record_dataset_reference(records, raw_name, name, act_type, "output", outp, params, base_record)
            else:
                tp = act.get("typeProperties", {})
                sql = tp.get("query") or tp.get("sql") or tp.get("storedProcedure")
                rec = base_record.copy()
                if isinstance(tp, dict):
                    rec["Values"].update({k: v for k, v in tp.items()})
                if sql:
                    rec.update({
                        "sql": sql,
                        "tables": list(extract_table_names_from_sql(sql)),
                        "columns": list(extract_column_names_from_sql(sql))
                    })
                records.append(rec)

        if not records:
            records.append({
                "pipeline": raw_name,
                "activity": "No Activity Found",
                "activityType": "N/A",
                "Parameter": param_dict or {"Info": "No Parameters"},
                "Values": {"Info": "No Activities"},
                "Triggers": ["No Triggers Found"]
            })
        return records

    # -------------------------------------------------------------------------
    def _record_dataset_reference(self, collector: List[Dict[str, Any]],
                                  raw_name: str,
                                  activity_name: str,
                                  activity_type: str,
                                  role: str,
                                  dsobj: Any,
                                  parameters: Dict[str, Any],
                                  base_record: Optional[Dict[str, Any]] = None):

        ds_name = None
        if isinstance(dsobj, dict):
            ds_name = dsobj.get("referenceName") or dsobj.get("name")
        elif isinstance(dsobj, str):
            ds_name = dsobj
        if not ds_name:
            ds_name = "UNKNOWN"

        details = {
            "pipeline": raw_name,
            "activity": activity_name,
            "role": role,
            "dataset": self._clean_name(ds_name),
            "activityType": activity_type,
            "Parameter": base_record.get("Parameter", {"Info": "No Parameters"}),
            "Values": {},
            "Triggers": base_record.get("Triggers", ["No Triggers Found"])
        }

        if ds_name in self.datasets:
            d = self.datasets[ds_name]
            props = d.get("properties", d)
            tp = props.get("typeProperties", {})
            values_info = []
            for k, v in tp.items():
                values_info.append(f"{k}={v}")
                details["Values"][k] = v
            details["Values.Info"] = "; ".join(values_info) if values_info else "No typeProperties found"
            details["dataset_file"] = ds_name
        else:
            details["Values.Info"] = "Dataset file missing"

        collector.append(details)
