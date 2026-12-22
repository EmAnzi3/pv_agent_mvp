"""Progress window, Sardegna duplicates, unread sources and re-check order of the cards."""
import json
import sys
import tempfile
import unittest
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import compare_json_report as cjr  # noqa: E402
import pv_signals  # noqa: E402
from app import data_quality as dq  # noqa: E402
from app import source_status  # noqa: E402
from doc_intel.queue import plan  # noqa: E402

PORTAL = "https://portal.sardegnasira.it/-/"


def row(title, proponent, towns, mw, slug=""):
    return {"source": "Sardegna", "title": title, "proponent": proponent, "region": "Sardegna", "province": "SS",
            "municipalities": towns, "power_mw": mw, "url": PORTAL + slug if slug else ""}


class ProgressWindow(unittest.TestCase):
    def test_window_starts_when_the_old_data_was_generated(self):
        self.assertEqual(pv_signals.as_utc("2026-12-10 16:26:50"), "2026-12-10T15:26:50Z")
        self.assertEqual(pv_signals.as_utc("2026-07-10 16:00:00"), "2026-07-10T14:00:00Z")
        self.assertIsNone(pv_signals.as_utc(""))

    def test_progress_asks_the_state_of_that_moment(self):
        asked = []

        def state(at=None):
            asked.append(at)
            phase = {"level": "Media", "phase": "possibile", "phase_label": "Avvio possibile entro 12 mesi"} if at is None \
                else {"level": None, "phase": "in_iter", "phase_label": "In iter"}
            return {"readiness": {"projects": {"k": phase}}, "cards": {"k": {}}}
        old = pv_signals.memory_state
        pv_signals.memory_state = state
        try:
            rows, note = pv_signals.progress([{"project_key": "k", "power_mw": 5}], "2026-12-04 16:06:02")
        finally:
            pv_signals.memory_state = old
        self.assertEqual(asked, [None, "2026-12-04T15:06:02Z"])
        self.assertEqual(len(rows), 1)
        self.assertIn("04/12/2026", note)


class SardegnaDuplicates(unittest.TestCase):
    def merged(self, *rows):
        return dq.dedupe_projects(list(rows))[0]

    def test_notice_and_search_row(self):
        out = self.merged(
            row('Impianto agrofotovoltaico denominato "ORI 1", della potenza di 44,7426 MWp',
                "CCEN ORISTANO 1 SRL % CCEN ORISTANO 1 GMBH", "ORISTANO, SIMAXIS, SANTA GIUSTA", 44.743),
            row('Verifica - Impianto "Agrofotovoltaico ORI 1" ricadente nel comune di Siamanna e altri comuni',
                "CCEN ORISTANO 1 S.r.l.", "Siamanna", 44.743, "ori-1"))
        self.assertEqual(len(out), 1)
        self.assertEqual(out[0]["proponent"], "CCEN ORISTANO 1 S.r.l.")
        self.assertEqual(out[0]["url"], PORTAL + "ori-1")
        self.assertEqual(out[0]["municipalities"], "Siamanna, Oristano, Simaxis, Santa Giusta")

    def test_two_notices_need_name_and_company(self):
        a = row('PAUR - Impianto denominato "San Marco" di 16 MW', "OPR Sun 30 S.r.l.", "Alghero", 16.0, "a")
        self.assertEqual(len(self.merged(a, row('PAUR - Impianto fotovoltaico denominato "San Marco” 16 MW',
                                                "OPR Sun 30 S.r.l.", "Alghero", 16.0, "b"))), 1)
        self.assertEqual(len(self.merged(a, row('PAUR - Impianto denominato "San Luca" di 16 MW',
                                                "OPR Sun 30 S.r.l.", "Alghero", 16.0, "c"))), 2)

    def test_same_power_other_company_stays(self):
        self.assertEqual(len(self.merged(row("Impianto a Sassari", "Alfa Solare S.r.l.", "Sassari", 24.9),
                                         row("PAUR - impianto a Sassari", "Beta Solare S.r.l.", "Sassari", 24.9, "x"))), 2)

    def test_date_is_not_a_company(self):
        self.assertTrue(dq.bad_proponent_reason("nel mese di dicembre 2026"))
        self.assertFalse(dq.bad_proponent_reason("Sole 2026 S.r.l."))


class UnreadSources(unittest.TestCase):
    def test_offline_source_keeps_its_last_good_date(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "s.json"
            good = source_status.record("toscana_atos", 250, path=p)["last_ok"]
            source_status.record("lazio", 300, path=p)
            source_status.record("toscana_atos", 0, source_status.readable(RuntimeError("ATOS: sito offline")), path=p)
            source_status.record("sicilia", 0, path=p)
            rows = cjr.unread_sources(p)
            self.assertEqual([r["source"] for r in rows], ["sicilia", "toscana_atos"])
            self.assertEqual((rows[1]["last_ok"], rows[1]["reason"]), (good, "sito offline"))
            self.assertIn("Fonti non lette in questo aggiornamento (2)", cjr.html_unread_sources(rows))
            self.assertEqual(cjr.unread_sources(Path(d) / "missing.json"), [])


class RecheckOrder(unittest.TestCase):
    def test_near_site_cards_first_and_free_places_filled(self):
        url = "https://va.mite.gov.it/it-IT/Oggetti/Info/"
        recs = [{"project_key": k, "url": url + str(i), "power_mw": i} for i, k in enumerate(["far", "near", "b1", "b2", "b3"], 1)]
        with tempfile.TemporaryDirectory() as d:
            data, mem = Path(d) / "data.json", Path(d) / "mem"
            data.write_text(json.dumps({"records": recs}))
            for sub in ("schede", "queue", "readiness"):
                (mem / sub).mkdir(parents=True)
            for k in ("far", "near"):
                (mem / "schede" / f"{k}.json").write_text(json.dumps({"project_key": k}))
            (mem / "queue" / "seen.json").write_text(json.dumps({r["project_key"]: "2026-01-01" for r in recs}))
            (mem / "queue" / "attempts.json").write_text(json.dumps({"far": {"last": "2026-10-01"}, "near": {"last": "2026-11-01"}}))
            (mem / "readiness" / "index.json").write_text(json.dumps({"projects": {"near": {"level": "Media"}, "far": {"level": None}}}))

            def keys(**kw):
                return [i["project_key"] for i in plan(data, mem, today=date(2026, 12, 22), record=False, **kw)]
            self.assertEqual(keys(max_items=3), ["b3", "b2", "b1"])                              # unchanged without the option
            self.assertEqual(keys(max_items=3, fill_refresh=10), ["b3", "b2", "near"])           # a place is kept
            self.assertEqual(keys(max_items=10, fill_refresh=10), ["b3", "b2", "b1", "near", "far"])
            self.assertEqual(keys(max_items=10, mode="refresh"), ["near", "far"])


if __name__ == "__main__":
    unittest.main()
