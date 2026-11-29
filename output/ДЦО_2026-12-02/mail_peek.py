# ДЦО 02.12: только чтение двух писем ДИКСИ 26.11 и двух 27.11, которые загрузчик не разобрал (закрытия с 28.11 и 29.11,
# продление): текст до цитаты и строки вложений xlsx. Ящик — только на чтение (BODY.PEEK, readonly), в базу ничего не пишется.
import sys, io
sys.path.insert(0, "/app")
import intake, openpyxl
WANT = {"<1d57b81a0b084eedb4964134816f3b0c@dixy.ru>", "<f8b381cc4c8b44aab39ae89e0ccca217@dixy.ru>",
        "<786783228aa7450185b4e382ef1a5d41@dixy.ru>", "<5c97fed62c1948d7b4d83c2d7713fd55@dixy.ru>"}
for m in intake.fetch_mails(lambda mid: mid in WANT):
    print("=====", m.message_id, m.at, m.subject)
    for part in m.msg.walk():
        ct = part.get_content_type(); fn = part.get_filename()
        if ct == "text/plain" and not fn:
            t = part.get_payload(decode=True).decode(part.get_content_charset() or "utf-8", "replace")
            cut = [i for i in (t.find("\nFrom:"), t.find("\nОт:"), t.find("-----Original")) if i > 0]
            print("--- текст:\n" + t[:min(cut) if cut else 3000][:3000])
        if fn and fn.lower().endswith(".xlsx"):
            print("--- вложение:", fn)
            wb = openpyxl.load_workbook(io.BytesIO(part.get_payload(decode=True)), read_only=True, data_only=True)
            for ws in wb.worksheets:
                print("лист", ws.title)
                for i, row in enumerate(ws.iter_rows(values_only=True)):
                    if any(v is not None for v in row):
                        print("\t".join("" if v is None else str(v) for v in row))
                    if i > 400: print("..."); break
