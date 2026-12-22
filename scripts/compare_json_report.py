from __future__ import annotations

import argparse
import sys
import csv
import html
import json
import re
from datetime import datetime
from pathlib import Path
from typing import Any


FIELDS_TO_COMPARE = [
    ("power_mw", "MW"),
    ("proponent", "Proponente"),
    ("region", "Regione"),
    ("province", "Provincia"),
    ("municipalities", "Comune/i"),
    ("status", "Stato"),
    ("status_raw", "Stato grezzo"),
    ("source_label", "Fonte"),
    ("source_group", "Gruppo fonte"),
    ("title", "Titolo"),
    ("url", "URL"),
]


def clean(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, list):
        return ", ".join(clean(x) for x in value if clean(x))
    if isinstance(value, dict):
        return json.dumps(value, ensure_ascii=False, sort_keys=True)
    return re.sub(r"\s+", " ", str(value)).strip()


def norm(value: Any) -> str:
    text = clean(value).lower()
    for src, dst in {
        "à": "a", "è": "e", "é": "e", "ì": "i", "ò": "o", "ù": "u",
        "’": "'", "‘": "'", "“": '"', "”": '"',
    }.items():
        text = text.replace(src, dst)
    text = re.sub(r"[^a-z0-9]+", " ", text)
    return re.sub(r"\s+", " ", text).strip()


def parse_float(value: Any) -> float | None:
    if value is None or value == "":
        return None
    if isinstance(value, (int, float)):
        return float(value)

    text = clean(value)
    text = re.sub(r"[^0-9,.\-]", "", text)

    if not text:
        return None

    if "," in text and "." in text:
        if text.rfind(",") > text.rfind("."):
            text = text.replace(".", "").replace(",", ".")
        else:
            text = text.replace(",", "")
    elif "," in text:
        text = text.replace(".", "").replace(",", ".")

    try:
        return float(text)
    except ValueError:
        return None


def fmt_mw(value: Any) -> str:
    number = parse_float(value)
    if number is None:
        return clean(value) or "n/d"
    return f"{number:,.3f}".replace(",", "X").replace(".", ",").replace("X", ".")


def load_records(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []

    data = json.loads(path.read_text(encoding="utf-8"))

    if isinstance(data, dict):
        records = data.get("records") or []
    elif isinstance(data, list):
        records = data
    else:
        records = []

    return [r for r in records if isinstance(r, dict)]


def record_key(record: dict[str, Any]) -> str:
    for field in ("project_key", "canonical_key", "id", "external_id"):
        value = clean(record.get(field))
        if value:
            return f"{field}:{value}"

    url = clean(record.get("url") or record.get("source_url"))
    if url:
        return f"url:{url}"

    source = clean(record.get("source_group") or record.get("source_label") or record.get("source"))
    title = norm(record.get("title"))
    province = norm(record.get("province"))
    municipalities = norm(record.get("municipalities"))

    return f"fallback:{source}|{title}|{province}|{municipalities}"


def index_records(records: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    result: dict[str, dict[str, Any]] = {}
    duplicates: dict[str, int] = {}

    for record in records:
        key = record_key(record)

        if key in result:
            duplicates[key] = duplicates.get(key, 1) + 1
            key = f"{key}#dup{duplicates[key]}"

        result[key] = record

    return result


def comparable(field: str, value: Any) -> str:
    if field == "power_mw":
        number = parse_float(value)
        return "" if number is None else f"{number:.6f}"
    return norm(value)


def display_value(field: str, value: Any) -> str:
    if field == "power_mw":
        return fmt_mw(value)
    return clean(value) or "n/d"


def source_of(record: dict[str, Any]) -> str:
    return clean(record.get("source_label") or record.get("source_group") or record.get("source")) or "n/d"


def location_of(record: dict[str, Any]) -> str:
    province = clean(record.get("province"))
    municipalities = clean(record.get("municipalities"))

    if province and municipalities:
        return f"{province} - {municipalities}"

    return province or municipalities or "n/d"


def title_of(record: dict[str, Any], max_len: int = 160) -> str:
    title = clean(record.get("title")) or "n/d"
    if len(title) > max_len:
        return title[: max_len - 1] + "…"
    return title


def url_of(record: dict[str, Any]) -> str:
    return clean(record.get("url") or record.get("source_url"))


def compare(old_records: list[dict[str, Any]], new_records: list[dict[str, Any]]) -> dict[str, Any]:
    old_idx = index_records(old_records)
    new_idx = index_records(new_records)

    old_keys = set(old_idx)
    new_keys = set(new_idx)

    added = [new_idx[k] for k in sorted(new_keys - old_keys)]
    removed = [old_idx[k] for k in sorted(old_keys - new_keys)]

    changed = []

    for key in sorted(old_keys & new_keys):
        old = old_idx[key]
        new = new_idx[key]
        diffs = []

        for field, label in FIELDS_TO_COMPARE:
            if comparable(field, old.get(field)) != comparable(field, new.get(field)):
                diffs.append({
                    "field": field,
                    "label": label,
                    "old": display_value(field, old.get(field)),
                    "new": display_value(field, new.get(field)),
                })

        if diffs:
            changed.append({
                "key": key,
                "record": new,
                "diffs": diffs,
            })

    return {
        "old_count": len(old_records),
        "new_count": len(new_records),
        "added": added,
        "removed": removed,
        "changed": changed,
    }


def esc(value: Any) -> str:
    return html.escape(clean(value))


def total_mw(records: list[dict[str, Any]]) -> float:
    total = 0.0
    for record in records:
        mw = parse_float(record.get("power_mw"))
        if mw is not None:
            total += mw
    return total


def html_record_table(title: str, records: list[dict[str, Any]], max_rows: int = 500) -> str:
    if not records:
        return f"<h2>{esc(title)}</h2><p>Nessun record.</p>"

    rows = []

    for record in records[:max_rows]:
        url = url_of(record)
        title_html = esc(title_of(record))

        if url:
            title_html = f'<a href="{esc(url)}" target="_blank" rel="noopener noreferrer">{title_html}</a>'

        rows.append(
            "<tr>"
            f"<td>{esc(source_of(record))}</td>"
            f"<td>{esc(record.get('region') or 'n/d')}</td>"
            f"<td>{esc(location_of(record))}</td>"
            f"<td>{esc(fmt_mw(record.get('power_mw')))}</td>"
            f"<td>{esc(record.get('proponent') or 'n/d')}</td>"
            f"<td>{title_html}</td>"
            "</tr>"
        )

    note = ""
    if len(records) > max_rows:
        note = f"<p><em>Mostrati {max_rows} record su {len(records)}.</em></p>"

    return f"""
    <h2>{esc(title)} ({len(records)})</h2>
    {note}
    <table>
      <thead>
        <tr>
          <th>Fonte</th>
          <th>Regione</th>
          <th>Localizzazione</th>
          <th>MW</th>
          <th>Proponente</th>
          <th>Titolo</th>
        </tr>
      </thead>
      <tbody>{''.join(rows)}</tbody>
    </table>
    """


def unread_sources(path: Path) -> list[dict[str, Any]]:
    """Sources that gave no data in the last run (written by app/main.py), with the last good reading."""
    try:
        status = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return []
    return [{"source": k, **v} for k, v in sorted(status.items()) if isinstance(v, dict) and not v.get("ok")]


def html_unread_sources(rows: list[dict[str, Any]]) -> str:
    if not rows:
        return ""
    body = "".join(
        f"<tr><td>{esc(r['source'])}</td><td>{esc(r.get('reason') or 'n/d')}</td>"
        f"<td>{esc('/'.join(reversed((r.get('last_ok') or '')[:10].split('-'))) or 'non nota')}</td></tr>" for r in rows)
    return (f"<section><h2>Fonti non lette in questo aggiornamento ({len(rows)})</h2>"
            "<p class=\"small\">I progetti di queste fonti restano nel radar con gli ultimi dati letti: "
            "novità e modifiche successive a quella data non ci sono.</p>"
            "<table><thead><tr><th>Fonte</th><th>Motivo</th><th>Ultima lettura riuscita</th></tr></thead>"
            f"<tbody>{body}</tbody></table></section>")


def html_changed_table(changed: list[dict[str, Any]], max_rows: int = 500) -> str:
    if not changed:
        return "<h2>Record modificati</h2><p>Nessun record.</p>"

    rows = []

    for item in changed[:max_rows]:
        record = item["record"]
        url = url_of(record)
        title_html = esc(title_of(record))

        if url:
            title_html = f'<a href="{esc(url)}" target="_blank" rel="noopener noreferrer">{title_html}</a>'

        diffs_html = "<ul>" + "".join(
            f"<li><strong>{esc(d['label'])}</strong>: {esc(d['old'])} → {esc(d['new'])}</li>"
            for d in item["diffs"]
        ) + "</ul>"

        rows.append(
            "<tr>"
            f"<td>{esc(source_of(record))}</td>"
            f"<td>{esc(record.get('region') or 'n/d')}</td>"
            f"<td>{esc(location_of(record))}</td>"
            f"<td>{esc(fmt_mw(record.get('power_mw')))}</td>"
            f"<td>{esc(record.get('proponent') or 'n/d')}</td>"
            f"<td>{title_html}</td>"
            f"<td>{diffs_html}</td>"
            "</tr>"
        )

    note = ""
    if len(changed) > max_rows:
        note = f"<p><em>Mostrati {max_rows} record modificati su {len(changed)}.</em></p>"

    return f"""
    <h2>Record modificati ({len(changed)})</h2>
    {note}
    <table>
      <thead>
        <tr>
          <th>Fonte</th>
          <th>Regione</th>
          <th>Localizzazione</th>
          <th>MW</th>
          <th>Proponente</th>
          <th>Titolo</th>
          <th>Modifiche</th>
        </tr>
      </thead>
      <tbody>{''.join(rows)}</tbody>
    </table>
    """


REALIZED_NOTE = ("Impianti arrivati a fine lavori o in esercizio dall'ultima pubblicazione: non sono più cantieri, "
                 "ma restano opportunità di noleggio per manutenzione e gestione. «Probabilmente realizzato» = "
                 "fine lavori prevista passata su un progetto autorizzato, senza atti successivi: da verificare.")


def html_progress_table(rows: list[dict[str, Any]], note: str, heading: str = "Avanzamenti verso il cantiere") -> str:
    if not rows:
        return f"<h2>{esc(heading)}</h2><p class=\"small\">{esc(note)}</p><p>Nessun record.</p>"
    body = []
    for item in rows:
        r = item["record"]
        diffs = "".join(f"<li><strong>{esc(d['label'])}</strong>: {esc(d['old'])} → {esc(d['new'])}</li>" for d in item["diffs"])
        url = url_of(r)
        title = esc(title_of(r))
        title = f'<a href="{esc(url)}" target="_blank" rel="noopener noreferrer">{title}</a>' if url else title
        loc = " - ".join(x for x in [clean(r.get("province")), clean(r.get("municipalities"))] if x) or "n/d"
        body.append(f"<tr><td>{esc(source_of(r))}</td><td>{esc(clean(r.get('region')))}</td><td>{esc(loc)}</td>"
                    f"<td>{esc(fmt_mw(r.get('power_mw')))}</td><td>{esc(clean(r.get('proponent')))}</td>"
                    f"<td>{title}</td><td><ul>{diffs}</ul></td></tr>")
    return (f"<h2>{esc(heading)} ({len(rows)})</h2><p class=\"small\">{esc(note)}</p><table><thead><tr>"
            "<th>Fonte</th><th>Regione</th><th>Localizzazione</th><th>MW</th><th>Proponente</th><th>Titolo</th>"
            f"<th>Cosa è cambiato</th></tr></thead><tbody>{''.join(body)}</tbody></table>")


def missing_fields(record: dict[str, Any]) -> list[str]:
    miss = []
    if not record.get("power_mw"):
        miss.append("MW")
    if clean(record.get("proponent")) in ("", "n/d"):
        miss.append("proponente")
    if clean(record.get("municipalities")) in ("", "n/d") and clean(record.get("province")) in ("", "n/d"):
        miss.append("localizzazione")
    return miss


def html_missing_table(rows: list[dict[str, Any]]) -> str:
    """New records with empty key fields: shown, not hidden, so they are checked before publishing."""
    if not rows:
        return ""
    body = []
    for r in rows:
        url = url_of(r)
        title = esc(title_of(r))
        title = f'<a href="{esc(url)}" target="_blank" rel="noopener noreferrer">{title}</a>' if url else title
        body.append(f"<tr><td>{esc(source_of(r))}</td><td>{esc(clean(r.get('region')))}</td><td>{title}</td>"
                    f"<td><strong>{esc(', '.join(missing_fields(r)))}</strong></td></tr>")
    return ("<section><h2>Nuovi progetti con dati mancanti (" + str(len(rows)) + ")</h2>"
            "<p class=\"small\">Campi non trovati nel portale. Si completano da soli dalla scheda documentale "
            "(lettura notturna dopo la pubblicazione) al prossimo aggiornamento; se restano vuoti, vanno segnalati.</p>"
            "<table><thead><tr><th>Fonte</th><th>Regione</th><th>Titolo</th><th>Mancano</th></tr></thead><tbody>"
            + "".join(body) + "</tbody></table></section>")


def build_html(result: dict[str, Any]) -> str:
    added = result["added"]
    removed = result["removed"]
    changed = result["changed"]

    return f"""<!doctype html>
<html lang="it">
<head>
<meta charset="utf-8">
<title>PV Agent - report cambiamenti</title>
<style>
body {{
  font-family: Arial, sans-serif;
  color: #111827;
  background: #f3f6f8;
  line-height: 1.45;
  margin: 0;
  padding: 24px;
}}
main {{
  max-width: 1500px;
  margin: 0 auto;
}}
h1 {{
  margin-bottom: 4px;
}}
.small {{
  color: #6b7280;
  font-size: 13px;
}}
.cards {{
  display: grid;
  grid-template-columns: repeat(6, minmax(140px, 1fr));
  gap: 12px;
  margin: 18px 0 24px;
}}
.card {{
  border: 1px solid #d1d5db;
  border-radius: 14px;
  padding: 14px;
  background: white;
}}
.card strong {{
  display: block;
  font-size: 28px;
  color: #0f172a;
}}
section {{
  background: white;
  border: 1px solid #d1d5db;
  border-radius: 14px;
  padding: 18px;
  margin-bottom: 20px;
  overflow-x: auto;
}}
table {{
  border-collapse: collapse;
  width: 100%;
  margin: 12px 0 8px;
  font-size: 13px;
}}
th, td {{
  border-bottom: 1px solid #e5e7eb;
  padding: 8px;
  vertical-align: top;
}}
th {{
  background: #f9fafb;
  text-align: left;
  position: sticky;
  top: 0;
}}
a {{
  color: #0f766e;
  font-weight: 700;
  text-decoration: none;
}}
ul {{
  margin: 0;
  padding-left: 18px;
}}
</style>
</head>
<body>
<main>
  <h1>PV Agent - report cambiamenti</h1>
  <p class="small">Generato il {esc(datetime.now().strftime("%d/%m/%Y %H:%M"))}</p>

  <div class="cards">
    <div class="card"><strong>{len(result.get("progress", []))}</strong>Avanzamenti verso il cantiere</div>
    <div class="card"><strong>{len(result.get("realized", []))}</strong>Progetti realizzati</div>
    <div class="card"><strong>{len(added)}</strong>Nuovi progetti</div>
    <div class="card"><strong>{len(changed)}</strong>Record modificati</div>
    <div class="card"><strong>{len(removed)}</strong>Progetti rimossi</div>
    <div class="card"><strong>{result["new_count"]}</strong>Record attuali</div>
  </div>

  <section>
    <h2>Riepilogo</h2>
    <p>
      Record precedenti: <strong>{result["old_count"]}</strong> → record attuali: <strong>{result["new_count"]}</strong><br>
      MW nuovi: <strong>{esc(fmt_mw(total_mw(added)))}</strong><br>
      MW rimossi: <strong>{esc(fmt_mw(total_mw(removed)))}</strong>
    </p>
  </section>

  {html_unread_sources(result.get("unread_sources", []))}
  <section>{html_progress_table(result.get("progress", []), result.get("progress_note", ""))}</section>
  <section>{html_progress_table(result.get("realized", []), REALIZED_NOTE, "Progetti realizzati")}</section>
  <section>{html_record_table("Nuovi progetti", added)}</section>
  {html_missing_table([r for r in added if missing_fields(r) and "terna" not in url_of(r)])}
  <section>{html_changed_table(changed)}</section>
  <section>{html_record_table("Progetti rimossi", removed)}</section>
</main>
</body>
</html>
"""


def write_csv(path: Path, result: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)

    with path.open("w", newline="", encoding="utf-8-sig") as f:
        writer = csv.writer(f, delimiter=";")
        writer.writerow([
            "change_type", "source", "region", "province", "municipalities",
            "mw", "proponent", "title", "field", "old_value", "new_value", "url"
        ])

        for item in result.get("progress", []) + result.get("realized", []):
            record = item["record"]
            for diff in item["diffs"]:
                writer.writerow([
                    "realized" if item.get("kind") == "realizzato" else "progress", source_of(record), clean(record.get("region")),
                    clean(record.get("province")), clean(record.get("municipalities")),
                    fmt_mw(record.get("power_mw")), clean(record.get("proponent")),
                    title_of(record, 300), diff["label"], diff["old"], diff["new"], url_of(record)
                ])

        for record in result["added"]:
            writer.writerow([
                "added", source_of(record), clean(record.get("region")),
                clean(record.get("province")), clean(record.get("municipalities")),
                fmt_mw(record.get("power_mw")), clean(record.get("proponent")),
                title_of(record, 300), "", "", "", url_of(record)
            ])

        for item in result["changed"]:
            record = item["record"]
            for diff in item["diffs"]:
                writer.writerow([
                    "changed", source_of(record), clean(record.get("region")),
                    clean(record.get("province")), clean(record.get("municipalities")),
                    fmt_mw(record.get("power_mw")), clean(record.get("proponent")),
                    title_of(record, 300), diff["label"], diff["old"], diff["new"], url_of(record)
                ])

        for record in result["removed"]:
            writer.writerow([
                "removed", source_of(record), clean(record.get("region")),
                clean(record.get("province")), clean(record.get("municipalities")),
                fmt_mw(record.get("power_mw")), clean(record.get("proponent")),
                title_of(record, 300), "", "", "", url_of(record)
            ])


def _zone_row(record: dict[str, Any], what: str) -> dict[str, Any]:
    return {
        "project_key": clean(record.get("project_key")),
        "region": clean(record.get("region")),
        "province": clean(record.get("province")),
        "municipalities": clean(record.get("municipalities")),
        "title": title_of(record, 300),
        "proponent": clean(record.get("proponent")),
        "power_mw": parse_float(record.get("power_mw")),
        "what": what,
    }


def write_json(path: Path, result: dict[str, Any], since: str = "") -> None:
    """Compact list of the news for the dashboard «La mia zona» (new projects and progress towards the site).

    Terna aggregates are left out: they are not projects. Lists are capped so the file stays small."""
    def live(record: dict[str, Any]) -> bool:
        return not (record.get("is_terna") or record.get("source") == "terna_econnextion")

    nuovi = [_zone_row(r, "nuovo") for r in result["added"] if live(r)][:1500]
    avanz = []
    for item in result.get("progress", []):
        record = item["record"]
        if not live(record):
            continue
        diffs = item.get("diffs") or []
        main = next((d for d in diffs if d.get("label") == "Fase"), diffs[0] if diffs else {})
        what = clean(main.get("new")) if main.get("label") == "Fase" else ": ".join(
            x for x in (clean(main.get("label")), clean(main.get("new"))) if x)
        avanz.append(_zone_row(record, what or "avanzamento"))
    realizzati = [_zone_row(item["record"], clean(item["diffs"][0].get("new")) or "Realizzato")
                  for item in result.get("realized", []) if live(item["record"])]
    payload = {
        "date": datetime.now().strftime("%Y-%m-%d"),
        "since": since,
        "counts": {"nuovi": len(nuovi), "avanzamenti": len(avanz), "realizzati": len(realizzati)},
        "nuovi": nuovi,
        "avanzamenti": avanz[:1500],
        "realizzati": realizzati[:1500],
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")


def _generated_at(path: Path, full: bool = False) -> str:
    try:
        data = json.loads(path.read_text(encoding="utf-8-sig"))
    except (OSError, ValueError):
        return ""
    summary = data.get("summary") if isinstance(data, dict) else None
    value = clean((summary or {}).get("generated_at"))
    return value if full else value[:10]


def main() -> int:
    parser = argparse.ArgumentParser(description="Confronta due data.json e genera report HTML/CSV.")
    parser.add_argument("--old", required=True)
    parser.add_argument("--new", required=True)
    parser.add_argument("--out-html", required=True)
    parser.add_argument("--out-csv", required=True)
    parser.add_argument("--out-json", help="news for the dashboard «La mia zona» (docs/changes_latest.json)")
    parser.add_argument("--source-status", default="data/source_status.json", help="outcome of each source, from the pipeline")
    parser.add_argument("--no-signals", action="store_true", help="skip the «avanzamenti verso il cantiere» section")
    args = parser.parse_args()

    old_records = load_records(Path(args.old))
    new_records = load_records(Path(args.new))

    result = compare(old_records, new_records)
    if not args.no_signals:
        try:
            sys.path.insert(0, str(Path(__file__).resolve().parent))
            from pv_signals import progress
            rows, result["progress_note"] = progress(new_records, _generated_at(Path(args.old), full=True))
            result["realized"] = [r for r in rows if r.get("kind") == "realizzato"]
            result["progress"] = [r for r in rows if r.get("kind") != "realizzato"]
        except Exception as exc:  # the report must come out anyway
            result["progress"], result["progress_note"] = [], f"Segnali di cantiere non disponibili ({exc})"[:200]

    result["unread_sources"] = unread_sources(Path(args.source_status))

    html_path = Path(args.out_html)
    csv_path = Path(args.out_csv)

    html_path.parent.mkdir(parents=True, exist_ok=True)
    html_path.write_text(build_html(result), encoding="utf-8")

    write_csv(csv_path, result)
    if args.out_json:
        write_json(Path(args.out_json), result, since=_generated_at(Path(args.old)))

    print("[compare-json-report]")
    print(f"old_records: {result['old_count']}")
    print(f"new_records: {result['new_count']}")
    print(f"added: {len(result['added'])}")
    print(f"changed: {len(result['changed'])}")
    print(f"removed: {len(result['removed'])}")
    print(f"progress: {len(result.get('progress', []))}")
    print(f"realized: {len(result.get('realized', []))}")
    print(f"unread_sources: {', '.join(r['source'] for r in result['unread_sources']) or 'nessuna'}")
    print(f"html: {html_path}")
    print(f"csv: {csv_path}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
