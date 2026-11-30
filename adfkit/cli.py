import argparse
import json
import sys

from . import core


def main(argv=None):
    p = argparse.ArgumentParser(prog="adfkit", description="Herramientas para pipelines de Azure Data Factory")
    sub = p.add_subparsers(dest="cmd", required=True)
    g = sub.add_parser("generate", help="genera un pipeline de copia desde una spec")
    g.add_argument("spec")
    g.add_argument("-o", "--out")
    for c, h in (("lint", "revisa un pipeline"), ("plan", "muestra capas de ejecucion"),
                 ("summary", "resumen del pipeline")):
        sub.add_parser(c, help=h).add_argument("pipeline")
    a = p.parse_args(argv)

    if a.cmd == "generate":
        text = json.dumps(core.generate(core.load(a.spec)), indent=2, ensure_ascii=False)
        if a.out:
            open(a.out, "w", encoding="utf-8").write(text + "\n")
            print(f"escrito {a.out}")
        else:
            print(text)
    elif a.cmd == "lint":
        issues = core.lint(core.load(a.pipeline))
        for lvl, msg in issues:
            print(f"[{lvl}] {msg}")
        errors = sum(1 for l, _ in issues if l == "ERROR")
        print(f"{errors} errores, {len(issues) - errors} avisos")
        return 1 if errors else 0
    elif a.cmd == "plan":
        for i, layer in enumerate(core.layers(core.load(a.pipeline)), 1):
            print(f"Capa {i}: {', '.join(layer)}")
    elif a.cmd == "summary":
        print(json.dumps(core.summary(core.load(a.pipeline)), indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
