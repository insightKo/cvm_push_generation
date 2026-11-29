import csv, pathlib, re
H = pathlib.Path(__file__).resolve().parent
golds = sorted({r["sku"] for r in csv.DictReader(open(H / "cand02.tsv", encoding="utf-8"), delimiter="\t")})
src = (H / "dco02_pull.py").read_text(encoding="utf-8")
assert src.count("GOLDS = []") == 1
(H / "dco02_pull_run.py").write_text(src.replace("GOLDS = []", f"GOLDS = {golds!r}"), encoding="utf-8")
print("кодов", len(golds))
