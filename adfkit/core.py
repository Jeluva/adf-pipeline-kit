"""Generacion y analisis de pipelines de Azure Data Factory (JSON de la factory)."""
import json
from collections import defaultdict


def load(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def activities(pipeline):
    return pipeline.get("properties", {}).get("activities", [])


def generate(spec):
    """Arma un pipeline de copia SQL -> Blob (Parquet/DelimitedText) desde una spec simple."""
    acts, prev = [], None
    for t in spec["tables"]:
        name = f"Copy_{t['schema']}_{t['name']}"
        act = {
            "name": name,
            "type": "Copy",
            "dependsOn": [],
            "policy": {"timeout": "0.02:00:00", "retry": spec.get("retry", 2),
                       "retryIntervalInSeconds": 30},
            "typeProperties": {
                "source": {"type": "AzureSqlSource",
                           "sqlReaderQuery": f"SELECT * FROM [{t['schema']}].[{t['name']}]"},
                "sink": {"type": "ParquetSink" if spec.get("format", "parquet") == "parquet"
                         else "DelimitedTextSink"},
            },
            "inputs": [{"referenceName": spec["source_dataset"], "type": "DatasetReference"}],
            "outputs": [{"referenceName": spec["sink_dataset"], "type": "DatasetReference",
                         "parameters": {"folder": f"{t['schema']}/{t['name']}"}}],
        }
        if spec.get("sequential") and prev:
            act["dependsOn"] = [{"activity": prev, "dependencyConditions": ["Succeeded"]}]
        acts.append(act)
        prev = name
    return {"name": spec["name"], "properties": {"activities": acts}}


def lint(pipeline):
    """Devuelve lista de (nivel, mensaje)."""
    out, acts = [], activities(pipeline)
    names = [a.get("name") for a in acts]
    if not acts:
        out.append(("ERROR", "el pipeline no tiene actividades"))
    for n in {n for n in names if names.count(n) > 1}:
        out.append(("ERROR", f"nombre de actividad duplicado: {n}"))
    for a in acts:
        n = a.get("name", "?")
        for d in a.get("dependsOn", []):
            if d.get("activity") not in names:
                out.append(("ERROR", f"{n}: depende de '{d.get('activity')}' que no existe"))
        if a.get("type") in ("Copy", "ExecuteDataFlow", "WebActivity"):
            pol = a.get("policy", {})
            if pol.get("retry", 0) == 0:
                out.append(("WARN", f"{n}: sin reintentos (policy.retry = 0)"))
            if pol.get("timeout", "0.12:00:00") == "7.00:00:00":
                out.append(("WARN", f"{n}: timeout por defecto de 7 dias"))
        if not a.get("typeProperties"):
            out.append(("WARN", f"{n}: sin typeProperties"))
    if cycle(acts):
        out.append(("ERROR", "hay un ciclo en las dependencias"))
    return out


def cycle(acts):
    deps = {a["name"]: [d["activity"] for d in a.get("dependsOn", [])] for a in acts}
    state = {}

    def visit(n):
        if state.get(n) == 1:
            return True
        if state.get(n) == 2 or n not in deps:
            return False
        state[n] = 1
        if any(visit(m) for m in deps[n]):
            return True
        state[n] = 2
        return False

    return any(visit(n) for n in deps)


def layers(pipeline):
    """Orden de ejecucion por capas: las de una misma capa corren en paralelo."""
    acts = activities(pipeline)
    if cycle(acts):
        raise ValueError("ciclo en las dependencias")
    deps = {a["name"]: {d["activity"] for d in a.get("dependsOn", [])} for a in acts}
    done, result = set(), []
    while len(done) < len(deps):
        ready = sorted(n for n, d in deps.items() if n not in done and d <= done)
        if not ready:
            raise ValueError("dependencias a actividades inexistentes")
        result.append(ready)
        done.update(ready)
    return result


def summary(pipeline):
    by_type = defaultdict(int)
    datasets = set()
    for a in activities(pipeline):
        by_type[a.get("type", "?")] += 1
        for r in a.get("inputs", []) + a.get("outputs", []):
            datasets.add(r["referenceName"])
    return {"name": pipeline.get("name"), "actividades": dict(by_type),
            "datasets": sorted(datasets), "capas": len(layers(pipeline))}
