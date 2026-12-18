import csv, time, datetime, urllib.request, urllib.parse, json, os, sys
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(ROOT, "data", "food_inspections.csv")
BASE = "https://data.cityofchicago.org/resource/4ijn-s7e5"
API = ["inspection_id","dba_name","aka_name","license_","facility_type","risk","address","city",
       "state","zip","inspection_date","inspection_type","results","violations","latitude","longitude","location"]
HEADER = ["Inspection ID","DBA Name","AKA Name","License #","Facility Type","Risk","Address","City",
          "State","Zip","Inspection Date","Inspection Type","Results","Violations","Latitude","Longitude","Location"]
PAGE = 10000
csv.field_size_limit(sys.maxsize)

def get(url, tries=6):
    for i in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "lakehouse-assignment"}), timeout=300) as r:
                return r.read().decode("utf-8")
        except Exception as e:
            print(f"  retry {i+1}/{tries}: {e}"); time.sleep(5 * (i + 1))
    raise SystemExit("download failed")

expected = int(json.loads(get(BASE + ".json?$select=count(*)"))[0]["count"])
print("Official row count:", expected)
print("Download started (UTC):", datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M"))
total, offset = 0, 0
with open(OUT, "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f); w.writerow(HEADER)
    while True:
        q = urllib.parse.urlencode({"$select": ",".join(API), "$order": ":id", "$limit": PAGE, "$offset": offset})
        rows = list(csv.reader(get(f"{BASE}.csv?{q}").splitlines(keepends=True)))[1:]
        if not rows: break
        for r in rows:
            d = r[10]
            if d: r[10] = datetime.datetime.strptime(d[:10], "%Y-%m-%d").strftime("%m/%d/%Y")
            w.writerow(r)
        total += len(rows); offset += PAGE
        print(f"  downloaded {total} / {expected}")
print("Rows written:", total, "| matches official count:", total == expected)
