import pathlib
H = pathlib.Path(__file__).resolve().parent
a65 = [x for x in (l.rstrip("\n").split("\t") for l in open(H / "assign65.out", encoding="utf-8")) if len(x) == 14 and x[0].isdigit()]
U65 = [(x[2], x[7]) for x in a65]
assert len(U65) == 65
src = (H / "dco02b_excl.py").read_text(encoding="utf-8")
assert src.count("U65 = []") == 1
(H / "dco02b_excl_run.py").write_text(src.replace("U65 = []", f"U65 = {U65!r}"), encoding="utf-8")
print("первых акций", len(U65), U65[0], U65[-1])
