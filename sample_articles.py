import csv

rows = list(csv.DictReader(open(
    "data/sec_exec_changes_2026-06-15_to_2026-06-30_enriched_with_articles.csv",
    encoding="utf-8-sig"
)))

seen = set()
count = 0

print(f"{'COMPANY':<32} {'EXECUTIVE':<22} {'SOURCE':<12} {'PUBLISHER':<28} HEADLINE")
print(f"{'':>4} URL")
print("-" * 150)

for r in rows:
    acc = r["accession_number"]
    if acc in seen or not r.get("article_url"):
        continue
    seen.add(acc)

    company   = r["company_name"][:31]
    executive = r["executive_name"][:21]
    source    = r["article_source"]
    publisher = r.get("article_publisher", "")[:27]
    headline  = r["article_headline"][:60]
    url       = r["article_url"]

    print(f"{company:<32} {executive:<22} {source:<12} {publisher:<28} {headline}")
    print(f"    {url}")
    print()

    count += 1
    if count >= 20:
        break
