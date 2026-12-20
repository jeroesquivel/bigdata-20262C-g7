"""Aplica la política de retención del Data Lake (sección 6.3 del diseño; sección `retention` de la config).

Borra las particiones ingest_date=D de Bronze y de quarantine más viejas que su límite. Por defecto solo lista
(dry-run); para borrar hay que pasar --aplicar. Nunca toca Landing, Silver, Gold ni los checkpoints, y nunca borra
el último snapshot de un maestro.

Uso:  python scripts/apply_retention.py [--aplicar] [--hoy AAAA-MM-DD] [--config RUTA]
"""
import argparse
import sys
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from cpa.config import load_config  # noqa: E402
from cpa.evidence import rel  # noqa: E402
from cpa.lake import apply_retention  # noqa: E402


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--aplicar", action="store_true", help="borra de verdad (sin esto, solo lista)")
    parser.add_argument("--hoy", help="fecha de referencia (por defecto, hoy)")
    parser.add_argument("--config", help="otro YAML (por ejemplo tests/fixtures/config_fixture.yaml)")
    args = parser.parse_args()

    cfg = load_config(args.config)
    today = date.fromisoformat(args.hoy) if args.hoy else date.today()
    plan = apply_retention(cfg, today=today, dry_run=not args.aplicar)
    print(f"Lago: {rel(cfg.lake_root)} | referencia: {today} | modo: {'aplicar' if args.aplicar else 'dry-run'}")
    if not plan:
        print("Nada para borrar: todas las particiones están dentro de su retención.")
    for item in plan:
        print(f"{item['accion']:18s} {item['zona']}/{item['tabla']}/{item['particion']} "
              f"({item['dias']} días; límite {item['limite_dias']})")


if __name__ == "__main__":
    main()
