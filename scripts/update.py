#!/usr/bin/env python3
"""Fetch openings from public company job feeds and write site/data/jobs.json. Standard library only."""
import concurrent.futures as cf, datetime as dt, html, json, os, pathlib, random, re, threading, time, urllib.error, urllib.parse, urllib.request

ROOT = pathlib.Path(__file__).resolve().parent.parent
OUT = ROOT / "site/data/jobs.json"
CACHE = ROOT / "scripts/workday_cache.json"   # facts already read from Workday postings, so each is opened once
SEEN = json.loads(CACHE.read_text()) if CACHE.exists() else {}
USED = {}
PREV = {j["url"]: j for j in json.loads(OUT.read_text())["jobs"]} if OUT.exists() else {}
START, WD_BUDGET, LATER = time.time(), int(os.environ.get("WD_BUDGET", 40)), []   # seconds; after that, leave unread Workday postings for the next run
TODAY = dt.datetime.now(dt.timezone.utc).date().isoformat()
MAX_YEARS = 4          # hide roles whose stated minimum experience is above this
STALE_DAYS = 240       # hide postings first published longer ago than this

QUANT = {"towerresearchcapital":"Tower Research","janestreet":"Jane Street","imc":"IMC Trading","optiverus":"Optiver",
 "akunacapital":"Akuna Capital","jumptrading":"Jump Trading","drweng":"DRW","flowtraders":"Flow Traders","point72":"Point72 / Cubist",
 "worldquant":"WorldQuant","squarepointcapital":"Squarepoint","aquaticcapitalmanagement":"Aquatic","virtu":"Virtu",
 "gravitonresearchcapital":"Graviton Research","alphagrepsecurities":"AlphaGrep","mavensecuritiesholdingltd":"Maven Securities",
 "mako":"Mako","xtxmarketstechnologies":"XTX Markets","quberesearchandtechnologies":"Qube Research","schonfeld":"Schonfeld","aqr":"AQR"}
GH = {"stripe":"Stripe","databricks":"Databricks","rubrik":"Rubrik","mongodb":"MongoDB","airbnb":"Airbnb","coinbase":"Coinbase",
 "groww":"Groww","razorpaysoftwareprivatelimited":"Razorpay","hackerrank":"HackerRank","figma":"Figma","datadog":"Datadog",
 "elastic":"Elastic","grafanalabs":"Grafana Labs","anthropic":"Anthropic","roblox":"Roblox","twilio":"Twilio","okta":"Okta",
 "zscaler":"Zscaler","druva":"Druva","purestorage":"Pure Storage","sumologic":"Sumo Logic","inmobi":"InMobi","glance":"Glance",
 "gleanwork":"Glean","observeai":"Observe.AI","truecaller":"Truecaller","gitlab":"GitLab","cloudflare":"Cloudflare","cockroachlabs":"Cockroach Labs"}
LV = {"cred":"CRED","meesho":"Meesho","zeta":"Zeta","paytm":"Paytm","jumpcloud":"JumpCloud","fampay":"FamPay","mindtickle":"Mindtickle",
 "hevodata":"Hevo Data","nium":"Nium","pocketfm":"Pocket FM","gopuff":"Gopuff"}
AB = {"openai":"OpenAI","notion":"Notion","sarvam":"Sarvam AI","elevenlabs":"ElevenLabs","snowflake":"Snowflake","clickhouse":"ClickHouse",
 "atlan":"Atlan","harvey":"Harvey","temporal":"Temporal","smallest":"Smallest AI","airwallex":"Airwallex","supabase":"Supabase","langchain":"LangChain","handshake":"Handshake"}
WD = [("nvidia","wd5","NVIDIAExternalCareerSite","NVIDIA","sde"),("adobe","wd5","external_experienced","Adobe","sde"),
 ("paypal","wd1","jobs","PayPal","sde"),("salesforce","wd12","External_Career_Site","Salesforce","sde"),
 ("mastercard","wd1","CorporateCareers","Mastercard","sde"),("blackrock","wd1","BlackRock_Professional","BlackRock","sde"),
 ("ms","wd5","External","Morgan Stanley","sde"),("expedia","wd108","search","Expedia","sde"),
 ("pwc","wd3","Global_Experienced_Careers","PwC","consulting"),("accenture","wd103","AccentureCareers","Accenture","consulting")]
VC_GH = {"a16z":"Andreessen Horowitz","bessemerventurepartners":"Bessemer"}

INDIA = re.compile(r"\b(india|bengaluru|bangalore|mumbai|gurugram|gurgaon|hyderabad|pune|new delhi|delhi|chennai|noida|kolkata|gift city|ahmedabad)\b", re.I)
HUBS = re.compile(r"\b(singapore|london|dubai|amsterdam|hong kong|new york|chicago|san francisco|zurich|paris)\b", re.I)
SWE = re.compile(r"software (development )?engineer|machine learning|mlops|(ai|ml|llm|genai) (research )?(engineer|scientist)|\bsde\b|\bswe\b|software developer|back-?end|full-?stack|platform engineer|data engineer|machine learning engineer|\bml engineer|\bai engineer|infrastructure engineer|distributed systems|compiler|site reliability|\bsre\b|member of technical staff|forward deployed|applied ai|production engineer|observability", re.I)
QT = re.compile(r"quant|trader|trading|researcher|research (engineer|scientist)|alpha|c\+\+|low.?latency|software|developer|python|data (engineer|scientist)|machine learning|reliability", re.I)
CONS = re.compile(r"consult|associate|delivery ai|\bai\b|data scien|strategy|forward deployed|software engineer|digital|technology", re.I)
VCT = re.compile(r"invest|venture|associate|analyst|talent|partner|deal|scout|founder|platform|fellow|engineer", re.I)
AI = re.compile(r"forward deployed|\bfde\b|machine learning|\bml\b|\bmlops\b|\bai\b|applied ai|\bllms?\b|agentic|deep learning|computer vision|\bnlp\b", re.I)
TOO_SENIOR = re.compile(r"\b(staff|principal|lead|manager|mgr|director|head|vp|vice president|president|architect|chief|expert|distinguished|fellow|sr\.? staff|iii|iv|l5|l6|sde[- ]?(3|4)|partner)\b", re.I)
JUNIOR = re.compile(r"\b(intern|internship|graduate|campus|new grad|university|apprentice|trainee|student|summer|off-cycle|phd)\b", re.I)
OFF = re.compile(r"\b(recruit|recruiter|talent acquisition|sales|account executive|payroll|legal|counsel|compliance|accountant|accounting|finance|treasury|office|executive assistant|copy editor|proposal|marketing|facilities|security (manager|officer)|human resources|hr|operations analyst|product control|tax|audit|events?|customer|solutions? (engineer|architect)|support|test engineer|sdet|qa|quality assurance|hardware|asic|fpga|network engineer|helpdesk|procurement|firmware|design verification)\b", re.I)
SKILLS = {"Python":r"\bpython\b","Go":r"\bgolang\b|\bgo\b(?=[,/ ]+(java|python|rust|c\+\+|kotlin|or))","C++":r"c\+\+","Kotlin":r"\bkotlin\b","Kafka":r"\bkafka\b",
 "Flink":r"\bflink\b","Kubernetes":r"\bkubernetes\b|\bk8s\b","AWS":r"\baws\b","GCP":r"\bgcp\b|google cloud","Databricks":r"\bdatabricks\b","LLMs / agents":r"\bllms?\b|\bagentic\b|generative ai|\bgenai\b|\brag\b",
 "Machine learning":r"machine learning|deep learning","PyTorch":r"\bpytorch\b","Statistics":r"\bstatistic(s|al)\b","Compilers":r"\bcompilers?\b|\bllvm\b","SQL":r"\bsql\b",
 "Distributed systems":r"distributed systems?","Observability":r"\bobservability\b|\bmonitoring\b|anomaly detection","Streaming / video":r"\bvideo\b|\bplayback\b","Backtesting":r"\bbacktest|\balphas?\b","Open source":r"open[- ]source"}
SKILLS = {k: re.compile(v, re.I) for k, v in SKILLS.items()}

WD_GATE, OPEN = threading.BoundedSemaphore(3), threading.BoundedSemaphore(16)

def req(url, body=None, raw=False):
    h = {"User-Agent":"Mozilla/5.0 (compatible; role-radar/1.0)","Accept":"text/html" if raw else "application/json"}
    if body is not None: h["Content-Type"] = "application/json"; body = json.dumps(body).encode()
    slow = "myworkdayjobs.com" in url   # one platform shared by many companies, so keep requests to it few and spaced
    for attempt in range(4):
        try:
            with (WD_GATE if slow else OPEN):
                if slow: time.sleep(0.15)
                with urllib.request.urlopen(urllib.request.Request(url, data=body, headers=h), timeout=12) as r:
                    t = r.read().decode("utf-8", "replace")
            break
        except urllib.error.HTTPError as e:
            if e.code not in (429, 502, 503) or attempt == 3: raise
            wait = e.headers.get("Retry-After") or ""
            time.sleep(min(int(wait), 20) if wait.isdigit() else 3 * 2**attempt + random.random())
    return t if raw else json.loads(t)

def text(s): return re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", html.unescape(html.unescape(s or "")))).strip()
def day(v):
    if not v: return None
    if isinstance(v, (int, float)): return dt.datetime.fromtimestamp(v/1000, dt.timezone.utc).date().isoformat()
    m = re.match(r"\d{4}-\d\d-\d\d", v)
    if m: return m[0]
    for f in ("%B %d, %Y", "%b %d, %Y"):
        try: return dt.datetime.strptime(re.sub(r"\s+", " ", v), f).date().isoformat()
        except ValueError: pass
def wd_day(s):
    s = (s or "").lower(); d = 0 if "today" in s else 1 if "yesterday" in s else None
    m = re.search(r"(\d+)(\+?) days", s)
    if m: d = int(m[1])
    return None if d is None else (dt.date.today()-dt.timedelta(days=d)).isoformat()

def job(track, company, title, loc, url, posted=None, deadline=None, body=""):
    return dict(track=track, company=company, title=re.sub(r"\s+"," ",title).strip(), location=re.sub(r"\s+"," ",loc or "").strip(" ,;"), url=url, posted=posted, deadline=deadline, body=body)

def greenhouse(slug, name, track):
    return [job(track, name, j["title"], j["location"]["name"], j["absolute_url"], day(j.get("first_published") or j.get("updated_at")), day(j.get("application_deadline")), text(j.get("content")))
            for j in req(f"https://boards-api.greenhouse.io/v1/boards/{slug}/jobs?content=true")["jobs"]]
def lever(slug, name, track):
    return [job(track, name, j["text"], "; ".join(j["categories"].get("allLocations") or [j["categories"].get("location") or ""]), j["hostedUrl"], day(j.get("createdAt")), None,
                text(j.get("descriptionPlain","")+" "+" ".join(x.get("content","") for x in j.get("lists",[]))))
            for j in req(f"https://api.lever.co/v0/postings/{slug}?mode=json")]
def ashby(slug, name, track):
    return [job(track, name, j["title"], "; ".join([j.get("location") or ""]+[x["location"] for x in j.get("secondaryLocations",[])]), j["jobUrl"], day(j.get("publishedAt")), None, j.get("descriptionPlain") or "")
            for j in req(f"https://api.ashbyhq.com/posting-api/job-board/{slug}")["jobs"]]
def unread(r):
    """Postings not opened this run: reuse what is already listed, otherwise wait for the next run."""
    LATER.append(r["url"]); o = PREV.get(r["url"])
    if o: r.update(location=o["location"], posted=o["posted"], deadline=o["deadline"], facts=[o["years"], o["skills"]]); return r
def workday(tenant, host, site, name, track):
    base = f"https://{tenant}.{host}.myworkdayjobs.com"; api = f"{base}/wday/cxs/{tenant}/{site}"
    found = {}
    for q in (["software engineer India","machine learning engineer India"] if track == "sde" else ["AI strategy consultant India","technology strategy consulting India"]):
        for off in (0, 20, 40):
            page = req(api+"/jobs", {"appliedFacets":{},"limit":20,"offset":off,"searchText":q})["jobPostings"]
            for j in page:
                if j.get("externalPath"): found[j["externalPath"]] = j
            if len(page) < 20: break
    def detail(item):
        p, j = item
        loc = (j.get("locationsText") or "")+" "+p.split("/")[2].replace("-"," ")
        r = job(track, name, j["title"], loc if INDIA.search(loc) else "", f"{base}/en-US/{site}{p}", wd_day(j.get("postedOn")))
        if not title_ok(r) or not INDIA.search(loc): return None
        if r["url"] in SEEN:
            USED[r["url"]] = SEEN[r["url"]]; r.update(SEEN[r["url"]]); return r
        if time.time() - START > WD_BUDGET: return unread(r)
        try:
            i = req(api+p)["jobPostingInfo"]
            r.update(body=text(i.get("jobDescription")), deadline=day(i.get("endDate")), location=i.get("location") or loc, posted=day(i.get("startDate")) or r["posted"])
            if not INDIA.search(r["location"]): r["location"] += ", India"
            r["facts"] = [years(r["body"]), skills_in(r)]
            USED[r["url"]] = {k: r[k] for k in ("location", "posted", "deadline", "facts")}
        except Exception: return unread(r)
        return r
    with cf.ThreadPoolExecutor(5) as pool:
        return [r for r in pool.map(detail, found.items()) if r]
def amazon():
    out = {}
    for q in ('"software development engineer ii"', '"machine learning engineer"'):
        for off in (0, 100):
            d = req("https://www.amazon.jobs/en/search.json?"+urllib.parse.urlencode({"base_query":q,"normalized_country_code[]":"IND","result_limit":100,"offset":off,"sort":"recent"}))["jobs"]
            for j in d:
                out[j["job_path"]] = job("sde","Amazon",j["title"],j.get("normalized_location") or j["city"]+", India","https://www.amazon.jobs"+j["job_path"],day(j.get("posted_date")),None,text(j.get("basic_qualifications","")+" "+j.get("description","")+" "+j.get("preferred_qualifications","")))
            if len(d) < 100: break
    return list(out.values())
def bcg():
    out = {}
    for q in ("software engineer india","AI india","consultant india","associate india"):
        t = req("https://careers.bcg.com/global/en/search-results?"+urllib.parse.urlencode({"keywords":q}), raw=True)
        o = json.JSONDecoder().raw_decode(t[t.index("{", t.index('"eagerLoadRefineSearch"')):])[0]
        for j in o["data"]["jobs"]:
            out[j["jobId"]] = job("consulting","BCG",j["title"],j.get("location"),f"https://careers.bcg.com/global/en/job/{j['jobId']}",day(j.get("postedDate")),None,text(j.get("descriptionTeaser")))
    return list(out.values())
def mckinsey():
    out = []
    for s in (1, 2):
        for j in req(f"https://gateway.mckinsey.com/apigw-x0cceuow60/v1/api/jobs/search?pageSize=20&start={s}&countries=India&lang=en")["docs"]:
            pairs = [c for c, n in zip(j["cities"], j["countries"]) if n == "India" and INDIA.search(c)]
            out.append(job("consulting","McKinsey",j["title"],", ".join(pairs[:4])+", India","https://www.mckinsey.com/careers/search-jobs/jobs/"+j["friendlyURL"],None,None,text(str(j.get("yourBackground",""))+" "+str(j.get("whatYouWillDo","")))))
    return out

def title_ok(j):
    t, k = j["title"], j["track"]
    if JUNIOR.search(t): return False
    if k == "vc": return bool(VCT.search(t)) and not re.search(r"\b(assistant|counsel|accountant|tax|payroll|director|head|general partner)\b", t, re.I)
    if TOO_SENIOR.search(t) or OFF.search(t): return False
    return bool({"sde":SWE,"quant":QT,"consulting":CONS}[k].search(t))
def years(body):
    """Strictest minimum among the first three 'N years' mentions; None if none is stated."""
    v = [int(m[1]) for m in re.finditer(r"(?<![\d.])(\d{1,2})\s*(?:\+|(?:-|–|to)\s*\d{1,2}\+?)?\s*(?:years?|yrs?|year\(s\))(?!\s+(?:old|ago|in a row))", body, re.I)]
    v = [x for x in v[:3] if x <= 15]
    return max(v) if v else None
def skills_in(j): return [k for k, r in SKILLS.items() if r.search(j["title"]+" "+j["body"])]
def facts(j): return j.get("facts") or [years(j["body"]), skills_in(j)]
def enrich(j):
    y, skills = facts(j); india = bool(INDIA.search(j["location"]))
    j.pop("body"); j.pop("facts", None)
    s = 40 + min(len(skills), 7)*5
    if y is not None: s += 12 if y <= 2 else 8 if y == 3 else -4
    if re.search(r"\b(ii|2)\b", j["title"], re.I): s += 8
    if re.search(r"\bsenior|\bsr\b", j["title"], re.I): s -= 12
    if india: s += 6
    if "Streaming / video" in skills: s += 10
    if AI.search(j["title"]) and (j["track"] == "sde" or (j["track"] == "consulting" and re.search(r"engineer|scientist", j["title"], re.I))): j["track"] = "ai"
    j.update(years=y, region="India" if india else "Abroad", skills=skills[:7], fit=max(5, min(s, 98)))
    return j
def keep(j):
    if not title_ok(j): return False
    if not (INDIA.search(j["location"]) or (j["track"] in ("quant","vc") and HUBS.search(j["location"]))): return False
    y = facts(j)[0]
    if y is not None and y > MAX_YEARS: return False
    if re.search(r"\b(senior|sr)\b", j["title"], re.I) and y is None: return False
    if j["deadline"] and j["deadline"] < TODAY: return False
    return not (j["posted"] and (dt.date.today()-dt.date.fromisoformat(j["posted"])).days > STALE_DAYS)

def sources():
    for k, v in QUANT.items(): yield v, lambda k=k, v=v: greenhouse(k, v, "quant")
    for k, v in GH.items(): yield v, lambda k=k, v=v: greenhouse(k, v, "sde")
    for k, v in VC_GH.items(): yield v, lambda k=k, v=v: greenhouse(k, v, "vc")
    for k, v in LV.items(): yield v, lambda k=k, v=v: lever(k, v, "sde")
    for k, v in AB.items(): yield v, lambda k=k, v=v: ashby(k, v, "sde")
    for w in WD: yield w[3], lambda w=w: workday(*w)
    yield "Amazon", amazon
    yield "BCG", bcg
    yield "McKinsey", mckinsey

def main():
    old = json.loads(OUT.read_text()) if OUT.exists() else {"jobs": []}
    prev = {j["url"]: j for j in old["jobs"]}
    jobs, failed = {}, []
    def run(s):
        try: return s[0], [enrich(j) for j in s[1]() if keep(j)], None
        except Exception as e: return s[0], [], f"{type(e).__name__}: {e}"[:120]
    src = sorted(sources(), key=lambda s: s[0] not in {w[3] for w in WD} | {"BCG", "Amazon"})   # slowest first
    with cf.ThreadPoolExecutor(24) as pool:
        for name, found, err in pool.map(run, src):
            if err:   # keep the last good copy rather than dropping a company's roles
                failed.append(name); print("FAILED", name, err)
                found = [j for j in old["jobs"] if j["company"] == name and not (j.get("deadline") and j["deadline"] < TODAY)]
            for j in found:
                j["first_seen"] = prev.get(j["url"], {}).get("first_seen", TODAY); jobs[j["url"]] = j
    CACHE.write_text(json.dumps({**{u: v for u, v in SEEN.items() if any(f"//{w[0]}." in u for w in WD if w[3] in failed)}, **USED}, indent=0, sort_keys=True))
    if len(failed) > len(src)/2: raise SystemExit("Most sources failed; keeping the existing data.")
    for j in json.loads((ROOT/"scripts/curated.json").read_text()):
        if "work.mercor.com/jobs/" in j["url"]:
            try:
                if "no longer accepting applications" in req(j["url"], raw=True): continue
            except Exception: pass
        if not j.get("deadline") or j["deadline"] >= TODAY:
            j["first_seen"] = prev.get(j["url"], {}).get("first_seen", TODAY); j["curated"] = True; jobs[j["url"]] = j
    uniq = {}
    for j in sorted(jobs.values(), key=lambda j: j["posted"] or "", reverse=True):   # newest copy of a repeated posting wins
        uniq.setdefault((j["company"], j["title"].lower().replace("–", "-"), j["location"].lower()), j)
    rows = sorted(uniq.values(), key=lambda j: (-j["fit"], j["company"], j["title"]))
    OUT.write_text(json.dumps({"updated": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"), "sources": len(src), "failed": failed, "jobs": rows}, indent=1, ensure_ascii=False))
    from collections import Counter
    print(len(rows), Counter((j["track"], j["region"]) for j in rows), "failed:", failed, "left for next run:", len(LATER), "seconds:", round(time.time()-START))
if __name__ == "__main__": main()
