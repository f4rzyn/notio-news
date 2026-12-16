"""
NOTIO BRIEF - یک گزارش روزانه (۲۲:۰۰ به وقت تهران)
گردآوری از RSS منابع رسمی/معتبر -> فیلتر و اعتبارسنجی -> Gemini -> یک پیام تلگرام
"""
import os, re, sys, json, time, calendar, html, requests, feedparser
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, time as dtime
from difflib import SequenceMatcher
from zoneinfo import ZoneInfo

# ───────────────────────── تنظیمات ─────────────────────────
TZ = ZoneInfo("Asia/Tehran")
CHAT = "@notiomarkets"
FOOTER = "@notiomarkets | @notiocommunity"
SLOT_HOURS = (22,)         # ساعت گزارش به وقت تهران (یک‌بار در روز)
WINDOW_HOURS = 24          # بازه خبری هر گزارش
GRACE_HOURS = 4            # اگر GitHub دیر اجرا کرد، تا چند ساعت بعد از ساعت گزارش هنوز مجاز است
MIN_IMPORTANCE = 6         # حداقل امتیاز اهمیت (۱ تا ۱۰) برای انتشار
MAX_ITEMS = 9              # حداکثر تعداد خبر در هر گزارش
MAX_CANDIDATES = 28        # تعداد خبر پیش‌فیلترشده که به مدل داده می‌شود
PREFILTER_MIN = 3          # حداقل امتیاز کلیدواژه‌ای برای ورود به فهرست نامزدها
MAX_PER_SOURCE = 5         # حداکثر نامزد از هر منبع
MSG_LIMIT = 3900           # سقف کاراکتر پیام (حد تلگرام ۴۰۹۶)
STATE_FILE = "state.json"
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) "
                    "Chrome/124.0 Safari/537.36",
      "Accept": "application/rss+xml, application/xml, text/xml, */*"}

# (آدرس RSS, نام نمایشی, نوع منبع, امتیاز اعتبار)
# official = نهاد رسمی | media = رسانه معتبر | niche = رسانه تخصصی (فقط با تأیید منبع دوم)
FEEDS = [
    ("https://www.federalreserve.gov/feeds/press_all.xml", "فدرال رزرو", "official", 3),
    ("https://www.federalreserve.gov/feeds/press_monetary.xml", "فدرال رزرو", "official", 3),
    ("https://www.bls.gov/feed/bls_latest.rss", "اداره آمار کار آمریکا (BLS)", "official", 3),
    ("https://apps.bea.gov/rss/rss.xml", "اداره تحلیل اقتصادی آمریکا (BEA)", "official", 3),
    ("https://www.eia.gov/rss/todayinenergy.xml", "اداره اطلاعات انرژی آمریکا (EIA)", "official", 3),
    ("https://www.ecb.europa.eu/rss/press.html", "بانک مرکزی اروپا", "official", 3),
    ("https://www.bankofengland.co.uk/rss/news", "بانک مرکزی انگلیس", "official", 3),
    ("https://www.boj.or.jp/en/rss/whatsnew.xml", "بانک مرکزی ژاپن", "official", 3),
    ("https://www.sec.gov/news/pressreleases.rss", "کمیسیون بورس آمریکا (SEC)", "official", 2),
    ("https://www.cnbc.com/id/20910258/device/rss/rss.html", "CNBC", "media", 0),
    ("https://www.cnbc.com/id/10000664/device/rss/rss.html", "CNBC", "media", 0),
    ("https://www.cnbc.com/id/100003114/device/rss/rss.html", "CNBC", "media", 0),
    ("https://feeds.content.dowjones.io/public/rss/mw_topstories", "MarketWatch", "media", 0),
    ("https://feeds.content.dowjones.io/public/rss/mw_marketpulse", "MarketWatch", "media", 0),
    ("https://www.coindesk.com/arc/outboundfeeds/rss/", "CoinDesk", "media", 0),
    ("https://investinglive.com/feed/news/", "investingLive", "media", 0),
    ("https://investinglive.com/feed/centralbank/", "investingLive", "media", 0),
    ("https://investinglive.com/feed/cryptocurrency/", "investingLive", "media", 0),
    ("https://finance.yahoo.com/news/rssindex", "Yahoo Finance", "media", 0),
    ("https://feeds.content.dowjones.io/public/rss/RSSMarketsMain", "وال‌استریت ژورنال", "media", 0),
    ("https://rss.nytimes.com/services/xml/rss/nyt/Economy.xml", "نیویورک‌تایمز", "media", 0),
    ("https://feeds.bloomberg.com/markets/news.rss", "Bloomberg", "media", 0),
    ("https://www.theblock.co/rss.xml", "The Block", "media", 0),
    ("https://www.financialjuice.com/feed.ashx?xy=rss", "FinancialJuice", "media", 0),
    ("https://www.odaily.news/rss", "Odaily", "media", 0),
    ("https://feeds.bbci.co.uk/news/business/rss.xml", "BBC Business", "media", 0),
    ("https://www.theguardian.com/business/rss", "Guardian Business", "media", 0),
    ("https://decrypt.co/feed", "Decrypt", "media", 0),
    ("https://www.investing.com/rss/news.rss", "Investing.com", "media", 0),
    ("https://www.investing.com/rss/news_25.rss", "Investing.com", "media", 0),
    ("https://www.investing.com/rss/news_14.rss", "Investing.com", "media", 0),
    ("https://www.investing.com/rss/news_95.rss", "Investing.com", "media", 0),
    ("https://www.investing.com/rss/news_1.rss", "Investing.com", "media", 0),
    ("https://www.investing.com/rss/news_11.rss", "Investing.com", "media", 0),
    ("https://www.investing.com/rss/news_301.rss", "Investing.com", "media", 0),
    ("https://seekingalpha.com/market_currents.xml", "Seeking Alpha", "media", 0),
    ("https://seekingalpha.com/feed.xml", "Seeking Alpha", "media", 0),
    ("https://www.ft.com/markets?format=rss", "Financial Times", "media", 0),
    ("https://www.ft.com/commodities?format=rss", "Financial Times", "media", 0),
    ("https://www.ft.com/global-economy?format=rss", "Financial Times", "media", 0),
    ("https://moxie.foxbusiness.com/google-publisher/latest.xml", "Fox Business", "media", 0),
    ("https://moxie.foxbusiness.com/google-publisher/markets.xml", "Fox Business", "media", 0),
    ("https://moxie.foxbusiness.com/google-publisher/economy.xml", "Fox Business", "media", 0),
    ("https://feeds.businessinsider.com/custom/all", "Business Insider", "media", 0),
    ("https://markets.businessinsider.com/rss/news", "Business Insider", "media", 0),
    ("https://www.fxstreet.com/rss/news", "FXStreet", "media", 0),
    ("https://www.cnbc.com/id/19836768/device/rss/rss.html", "CNBC", "media", 0),
    ("https://www.cnbc.com/id/15839069/device/rss/rss.html", "CNBC", "media", 0),
    ("https://feeds.content.dowjones.io/public/rss/mw_realtimeheadlines", "MarketWatch", "media", 0),
    ("https://oilprice.com/rss/main", "OilPrice", "media", 0),
    ("https://cointelegraph.com/rss", "Cointelegraph", "media", 0),
    ("https://www.mining.com/feed/", "Mining.com", "media", 0),
]
KIND_RANK = {"official": 0, "media": 1, "niche": 2}

CAT_TITLES = {
    "macro": "🏛 اقتصاد کلان",
    "energy": "انرژی و فلزات 🛢️",
    "stocks": "📈 بازار سهام",
    "fx": "📊 فارکس",
    "crypto": "₿ کریپتو",
}

# کلیدواژه -> وزن (فقط برای پیش‌فیلتر؛ تصمیم نهایی اهمیت با مدل است)
KEYWORDS = {
    "macro": {
        r"federal reserve|\bfed\b|fomc|powell|monetary policy": 5,
        r"rate cut|rate hike|interest rate|rates? decision|policy rate": 5,
        r"\bcpi\b|inflation|\bpce\b|\bppi\b|nonfarm|payrolls|jobs report|unemployment|employment situation": 5,
        r"\bgdp\b|recession|tariff|treasury yield|debt ceiling|retail sales|\bpmi\b": 4,
        r"\becb\b|lagarde|bank of japan|\bboj\b|bank of england|\bboe\b|\bpboc\b|central bank": 4,
    },
    "energy": {
        r"\bopec\+?\b": 5,
        r"crude|brent|\bwti\b|oil price|oil prices|natural gas|\blng\b": 4,
        r"oil (?:surge|jump|plunge|tumble|fall|rise|slide)|strait of hormuz|inventories|stockpiles": 3,
        r"\boil\b|refinery|\bshale\b|petroleum": 2,
    },
    "stocks": {
        r"s&p 500|nasdaq|dow jones|wall street|stoxx|nikkei": 3,
        r"stock market|stocks (?:plunge|tumble|surge|rally|jump|fall|slide)|correction": 4,
        r"record high|sell-?off|crash|plunge|circuit breaker": 3,
        r"earnings|nvidia|apple|tesla|microsoft|\bipo\b|guidance": 2,
    },
    "fx": {
        r"dollar index|\bdxy\b|\busd/jpy\b|eur/usd|gbp/usd|usd/jpy|forex": 4,
        r"\bdollar\b|\byen\b|\beuro\b|sterling|currency": 2,
    },
    "energy_metals": {
        r"\bgold\b|\bsilver\b|\bcopper\b|platinum|palladium|lithium|iron ore": 3,
        r"bullion|precious metals|gold price|copper price": 3,
    },
    "crypto": {
        r"bitcoin|\bbtc\b|ethereum|\beth\b": 3,
        r"\betf\b|\bsec\b|regulation|\bban\b|hack|exploit|liquidat": 3,
        r"all-time high|record high|crash|plunge|surge": 3,
        r"binance|coinbase|stablecoin|tether|\bcrypto\b": 2,
    },
}

PENALTY = (r"stocks? to buy|best stocks|how to|should you|top \d+|motley|\bopinion\b|\bsponsored\b|"
           r"podcast|\bwatch\b:|here's why you|horoscope|celebrity|sports|\bnfl\b|\bnba\b|"
           r"prop trad|best (?:forex|online|futures|crypto) brokers|webinar|loyalty program|get certified")

POLITICS = (r"election|midterm|campaign trail|ceasefire|cease-fire|peace talks|impeach|parliament|"
            r"lawmakers|white house says|kremlin|protest|\bcoup\b|diplomat|summit|treaty|"
            r"military strike|missile|invasion|airstrike|\bwar\b|\bgaza\b|\bukraine\b")

STOP = set("the a an of to in on for and or at by with as from is are was were be will after amid "
           "over its it that this says say new us u.s. than more into about up down".split())

P2E = str.maketrans("۰۱۲۳۴۵۶۷۸۹٠١٢٣٤٥٦٧٨٩٫٬", "01234567890123456789.,")


# ───────────────────────── زمان‌بندی ─────────────────────────
def current_slot(now):
    """آخرین ساعت گزارش (۱۰ یا ۲۲ تهران) که گذشته است + شروع پنجره خبری."""
    slots = []
    for d in (now.date() - timedelta(days=1), now.date()):
        for h in SLOT_HOURS:
            slots.append(datetime.combine(d, dtime(h, 0), tzinfo=TZ))
    slot = max(s for s in slots if s <= now)
    start = slot - timedelta(hours=WINDOW_HOURS)
    return slot, start


# ───────────────────────── ابزارهای متن ─────────────────────────
def clean(raw):
    raw = raw or ""
    raw = re.sub(r"(?is)<(script|style|noscript|header|footer|nav).*?</\1>", " ", raw)
    raw = re.sub(r"<[^>]+>", " ", raw)
    return re.sub(r"\s+", " ", html.unescape(raw)).strip()


def tokens(title):
    words = re.findall(r"[a-z0-9&%$.]+", title.lower())
    return {w for w in words if w not in STOP and len(w) > 1}


def similar(a, b):
    ta, tb = tokens(a), tokens(b)
    if not ta or not tb:
        return 0.0
    jac = len(ta & tb) / len(ta | tb)
    seq = SequenceMatcher(None, a.lower(), b.lower()).ratio()
    return max(jac, seq * 0.9)


def score(title, summary):
    text = f"{title} {summary}".lower()
    best_cat, best, total = "", 0, 0
    for cat, kws in KEYWORDS.items():
        s = sum(w for pat, w in kws.items() if re.search(pat, text))
        total += s
        if s > best:
            best_cat, best = ("energy" if cat == "energy_metals" else cat), s
    if re.search(PENALTY, text):
        total -= 8
    if re.search(POLITICS, text):
        total -= 6                      # اخبار سیاسی به‌سختی وارد نامزدها می‌شوند
    return total, best_cat


# ───────────────────────── وضعیت (جلوگیری از انتشار تکراری) ─────────────────────────
def load_state():
    try:
        with open(STATE_FILE, encoding="utf-8") as f:
            st = json.load(f)
    except Exception:
        st = {}
    st.setdefault("slots", {})
    st.setdefault("titles", [])
    return st


def save_state(st):
    keys = sorted(st["slots"])[-60:]
    st["slots"] = {k: st["slots"][k] for k in keys}
    st["titles"] = st["titles"][-200:]
    with open(STATE_FILE, "w", encoding="utf-8") as f:
        json.dump(st, f, ensure_ascii=False, indent=1)


# ───────────────────────── گردآوری خبر ─────────────────────────
def fetch_feed(feed):
    url, name, kind, bonus = feed
    try:
        r = requests.get(url, headers=UA, timeout=25)
        r.raise_for_status()
        parsed = feedparser.parse(r.content)
        return feed, parsed.entries, None
    except Exception as ex:
        return feed, [], str(ex)[:120]


def collect(start_ts, end_ts):
    with ThreadPoolExecutor(max_workers=8) as ex:
        results = list(ex.map(fetch_feed, FEEDS))
    cands, ok = [], 0
    for (url, name, kind, bonus), entries, err in results:
        if err:
            print(f"✗ {name} ({url}): {err}")
            continue
        ok += 1
        used = nodate = 0
        for e in entries:
            t = e.get("published_parsed")   # فقط تاریخ انتشار؛ تاریخ به‌روزرسانی ملاک نیست
            if not t:
                nodate += 1
                continue
            ts = calendar.timegm(t)
            if not (start_ts < ts <= end_ts):
                continue
            title = clean(e.get("title", ""))
            summary = clean(e.get("summary", ""))
            link = e.get("link", "")
            if not title or not link:
                continue
            s, cat = score(title, summary)
            if s > 0:
                s += bonus
            cands.append({"score": s, "cat": cat, "ts": ts, "source": name, "kind": kind,
                          "title": title, "summary": summary, "link": link,
                          "confirmations": 0, "sources": {name}})
            used += 1
        print(f"✓ {name}: {len(entries)} آیتم، {used} در بازه، {nodate} بدون تاریخ انتشار")
    return cands, ok


def dedupe_and_verify(cands, sent_titles):
    """حذف تکراری‌ها (با گزارش‌های قبلی و داخل همین فهرست) و شمارش تأییدهای مستقل."""
    cands = [c for c in cands if c["score"] >= PREFILTER_MIN
             and not any(similar(c["title"], t) >= 0.6 for t in sent_titles)]
    cands.sort(key=lambda c: (KIND_RANK[c["kind"]], -c["score"], -c["ts"]))
    kept = []
    for c in cands:
        dup = next((k for k in kept if similar(c["title"], k["title"]) >= 0.55), None)
        if dup:
            if c["source"] not in dup["sources"]:
                dup["sources"].add(c["source"])
                dup["confirmations"] += 1
            continue
        kept.append(c)
    kept.sort(key=lambda c: (-(c["score"] + 2 * c["confirmations"]), -c["ts"]))
    counts, capped = {}, []                  # جلوگیری از تسلط یک منبع بر فهرست
    for c in kept:
        counts[c["source"]] = counts.get(c["source"], 0) + 1
        if counts[c["source"]] <= MAX_PER_SOURCE:
            capped.append(c)
    return capped[:MAX_CANDIDATES]


def article_text(c):
    try:
        r = requests.get(c["link"], headers=UA, timeout=20)
        txt = clean(r.text)
        if r.status_code == 200 and len(txt) > 800:
            return txt[:2500]
    except Exception as ex:
        print("دریافت متن ناموفق:", c["source"], str(ex)[:80])
    return c["summary"]


# ───────────────────────── Gemini ─────────────────────────
def gemini_models(key):
    preferred = ["gemini-flash-latest", "gemini-flash-lite-latest"]
    try:
        r = requests.get("https://generativelanguage.googleapis.com/v1beta/models",
                         params={"key": key, "pageSize": 100}, timeout=30)
        names = [m["name"].split("/")[-1] for m in r.json().get("models", [])
                 if "generateContent" in m.get("supportedGenerationMethods", [])]
    except Exception as ex:
        print("دریافت لیست مدل‌ها ناموفق:", ex)
        names = []
    bad = ("image", "tts", "live", "audio", "embedding", "robotics", "exp", "thinking",
           "omni", "preview", "vision", "computer", "customtools")
    extra = [n for n in names if "flash" in n and not any(b in n for b in bad) and n not in preferred]
    extra.sort(key=lambda n: ("lite" in n, n))
    return (preferred + extra)[:6]


PROMPT = """تو سردبیر ارشد یک رسانه اقتصادی فارسی (Notio Markets) هستی. فهرست خبرهای زیر از منابع رسمی و رسانه‌های معتبر بین‌المللی گرفته شده است.
وظیفه: مهم‌ترین و اثرگذارترین خبرها را انتخاب کن و برای یک بولتن حرفه‌ای تلگرامی به فارسی بنویس.

حوزه‌های مجاز (category): macro (اقتصاد کلان، سیاست پولی، بانک‌های مرکزی، داده‌های اقتصادی)، energy (نفت، گاز، انرژی و همچنین طلا، نقره، مس و سایر فلزات؛ این دو بازار یک حوزه‌اند)،
stocks (سهام و شاخص‌ها و شرکت‌های بزرگ)، fx (فارکس)، crypto (کریپتو).

قواعد انتخاب:
- فقط خبرهایی که واقعاً بر بازارها اثر می‌گذارند. هرگز برای پر کردن گزارش خبر کم‌اهمیت انتخاب نکن. اگر خبر مهمی نیست، items را خالی برگردان.
- فقط خبر اقتصادی و مالی. هیچ خبر سیاسی منتشر نکن: انتخابات، احزاب، دیپلماسی، جنگ و درگیری نظامی، مذاکرات سیاسی، اظهارات سیاستمداران درباره موضوعات غیراقتصادی، حتی اگر منبع به واکنش بازار اشاره کرده باشد.
- استثنا: تصمیم‌ها و داده‌های رسمی اقتصادی (بانک مرکزی، آمار رسمی، بودجه و تعرفه‌های مشخص با محتوای اقتصادی). در این موارد هم لحن خبر اقتصادی باشد، نه سیاسی.
- تعداد خبر هر حوزه به‌طور میانگین ۱ تا ۲ باشد و به اهمیت خبرها بستگی دارد: اگر خبر مهم بیشتری بود یکی بیشتر، اگر کمتر بود یکی کمتر (حتی صفر). برای کریپتو میانگین ۱ خبر. حوزه «انرژی و فلزات» دو بازار را پوشش می‌دهد و می‌تواند یکی بیشتر داشته باشد (میانگین ۲ تا ۳ خبر، از هر دو بازار). حوزه‌ای که خبر مهم ندارد را خالی بگذار.
- اخبار اجتماعی، سرگرمی و غیرمالی را رد کن.
- محتوای تبلیغاتی، آموزشی، پراپ‌تریدینگ و معرفی کارگزار را رد کن.
- اگر چند خبر یک رویداد را پوشش می‌دهند، فقط یکی را (بهترین/رسمی‌ترین) انتخاب کن.
- خبرهای تحلیلی، توصیه‌ای یا «چه سهمی بخریم» را رد کن.
- importance عدد ۱ تا ۱۰ است؛ ۸ به بالا فقط برای رویدادهای واقعاً بزرگ (تصمیم نرخ بهره، داده‌های کلیدی، تحول بزرگ بازار).

قواعد نگارش:
- فقط بر اساس متن همین خبر بنویس. هیچ عدد، درصد، نقل‌قول یا رویدادی از خودت اضافه نکن و عددها را دقیقاً با همان فرمت متن اصلی بنویس (مثلاً 4.25% یا 25 basis points را تبدیل نکن).
- فارسی روان، رسمی و خبری؛ بدون ترجمه تحت‌اللفظی و بدون تیتر هیجانی یا کلیک‌بیت.
- نام‌های تخصصی در صورت نیاز با معادل انگلیسی، مثل «شاخص قیمت مصرف‌کننده (CPI)».
- headline: تیتر کوتاه و دقیق.
- detail: فقط برای خبرهای با importance حداقل ۷، یک یا دو جمله توضیح تکمیلی؛ در غیر این صورت رشته خالی.
- واقعیت خبری را از تحلیل احتمالی جدا کن. هیچ توصیه خرید، فروش یا سیگنال معاملاتی ننویس.
- حداکثر {MAX} خبر.

خروجی فقط JSON معتبر به این شکل:
{"items":[{"id":<شماره خبر>,"category":"macro|energy|stocks|fx|crypto","headline":"...","detail":"...","importance":<1-10>}]}

اخبار (بازه: {WINDOW}):
{DATA}
"""


def ask_gemini(key, cands, window_label):
    blocks = []
    for i, c in enumerate(cands):
        when = datetime.fromtimestamp(c["ts"], TZ).strftime("%Y-%m-%d %H:%M")
        tag = {"official": "منبع رسمی", "media": "رسانه معتبر", "niche": "رسانه تخصصی"}[c["kind"]]
        blocks.append(f"[id={i}] منبع: {c['source']} ({tag}) | انتشار: {when} Tehran | "
                      f"تأیید منابع مستقل دیگر: {c['confirmations']}\n"
                      f"Title: {c['title']}\nText: {c['text']}\n")
    prompt = (PROMPT.replace("{MAX}", str(MAX_ITEMS)).replace("{WINDOW}", window_label)
              .replace("{DATA}", "\n".join(blocks)))
    for model in gemini_models(key):
        for attempt in range(2):
            try:
                r = requests.post(
                    f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent",
                    params={"key": key},
                    json={"contents": [{"parts": [{"text": prompt}]}],
                          "generationConfig": {"responseMimeType": "application/json",
                                               "temperature": 0.3}},
                    timeout=120)
                j = r.json()
                if "candidates" not in j:
                    print(f"مدل {model} (کد {r.status_code}):", r.text[:300])
                    if r.status_code in (429, 500, 503) and attempt == 0:
                        time.sleep(30)
                        continue
                    break
                raw = j["candidates"][0]["content"]["parts"][0]["text"]
                raw = re.sub(r"^```(?:json)?|```$", "", raw.strip()).strip()
                data = json.loads(raw)
                if isinstance(data.get("items"), list):
                    print("مدل استفاده‌شده:", model)
                    return data["items"]
                print(f"مدل {model}: ساختار خروجی نامعتبر:", raw[:200])
                break
            except Exception as ex:
                print(f"مدل {model} ناموفق بود:", str(ex)[:200])
                break
    return None


# ───────────────────────── اعتبارسنجی خروجی مدل ─────────────────────────
def numbers(s):
    s = (s or "").translate(P2E)
    out = set()
    for n in re.findall(r"\d[\d,]*\.?\d*", s):
        n = n.replace(",", "").rstrip(".")
        if len(n.replace(".", "")) >= 2:      # اعداد تک‌رقمی عادی نادیده گرفته می‌شوند
            out.add(n)
    # درصدها (حتی تک‌رقمی) باید دقیقاً با منبع بخوانند
    for n in re.findall(r"(\d[\d,]*\.?\d*)\s*(?:%|درصد|percent|per cent)", s):
        out.add(n.replace(",", "").rstrip("."))
    return out


def validate(items, cands):
    good, seen_ids = [], set()
    for it in items:
        try:
            idx = int(it["id"])
            c = cands[idx]
            cat = it["category"]
            if cat == "metals":
                cat = "energy"
            imp = int(it["importance"])
            headline = str(it["headline"]).strip()
        except Exception:
            print("آیتم نامعتبر حذف شد:", str(it)[:100])
            continue
        if idx in seen_ids or cat not in CAT_TITLES or not headline or imp < MIN_IMPORTANCE:
            continue
        detail = str(it.get("detail") or "").strip() if imp >= 7 else ""
        src_nums = numbers(c["title"] + " " + c["text"] + " " + c["summary"])
        if numbers(headline) - src_nums:
            print(f"✗ حذف (عدد تیتر با منبع نمی‌خواند): {c['title'][:60]}")
            continue
        if numbers(detail) - src_nums:
            detail = ""                       # خبر می‌ماند، فقط توضیح مشکوک حذف می‌شود
        seen_ids.add(idx)
        good.append({"cat": cat, "headline": headline, "detail": detail,
                     "importance": imp, "source": c["source"], "en_title": c["title"]})
    good.sort(key=lambda x: -x["importance"])
    # سهمیه هر حوزه: پایه ۲ (کریپتو ۱)، یکی بیشتر فقط برای خبر بسیار مهم
    base = {"crypto": 1, "energy": 3}
    extra_min = {"crypto": 8}
    used, out = {}, []
    for it in good:
        cat = it["cat"]
        n = used.get(cat, 0)
        cap = base.get(cat, 2)
        if n < cap or (n == cap and it["importance"] >= extra_min.get(cat, 9)):
            out.append(it)
            used[cat] = n + 1
        else:
            print(f"✂ سهمیه حوزه {cat} پر است: {it['en_title'][:60]}")
    return out


# ───────────────────────── ساخت پیام ─────────────────────────
def render(items, slot):
    esc = lambda s: html.escape(s.strip())
    out = ["<b>NOTIO BRIEF</b> | مرور مهم‌ترین اخبار اقتصادی روز"]
    order = []
    for it in items:                           # ترتیب حوزه‌ها بر اساس مهم‌ترین خبر هر حوزه
        if it["cat"] not in order:
            order.append(it["cat"])
    for cat in order:
        out += ["", f"<b>{CAT_TITLES[cat]}</b>"]
        for it in [x for x in items if x["cat"] == cat]:
            out += ["", f"▪️ <b>{esc(it['headline'])}</b>"]
            if it["detail"]:
                out.append(esc(it["detail"]))
            out.append(f"<i>{esc(it['source'])}</i>")
    out += ["", FOOTER]
    return "\n".join(out)


def fit_message(items, slot):
    items = list(items)[:MAX_ITEMS]
    msg = render(items, slot)
    while len(msg) > MSG_LIMIT and len(items) > 1:
        items.remove(min(items, key=lambda x: x["importance"]))   # کم‌اهمیت‌ترین حذف می‌شود
        msg = render(items, slot)
    return msg, items


# ───────────────────────── تلگرام ─────────────────────────
def send_telegram(token, text):
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    for attempt in range(4):
        try:
            r = requests.post(url, json={"chat_id": CHAT, "text": text, "parse_mode": "HTML",
                                         "disable_web_page_preview": True}, timeout=30)
            if r.status_code == 200:
                return True
            if r.status_code == 429:
                wait = r.json().get("parameters", {}).get("retry_after", 5)
                print(f"محدودیت تلگرام؛ {wait} ثانیه صبر")
                time.sleep(min(wait + 1, 60))
                continue
            if r.status_code >= 500:
                time.sleep(5 * (attempt + 1))
                continue
            print("خطای تلگرام:", r.status_code, r.text[:300])
            return False
        except requests.RequestException as ex:
            print("خطای شبکه تلگرام:", str(ex)[:100])
            time.sleep(5 * (attempt + 1))
    return False


# ───────────────────────── اجرای اصلی ─────────────────────────
def main():
    now = datetime.now(TZ)
    manual = os.environ.get("GITHUB_EVENT_NAME") == "workflow_dispatch"
    dry = os.environ.get("DRY_RUN", "").lower() == "true"
    slot, _ = current_slot(now)
    key = slot.strftime("%Y-%m-%dT%H:%M")
    print(f"اکنون (تهران): {now:%Y-%m-%d %H:%M} | گزارش: {key} | حالت: "
          f"{'دستی' if manual else 'زمان‌بندی‌شده'}{' (آزمایشی)' if dry else ''}")

    if not manual and now - slot > timedelta(hours=GRACE_HOURS):
        print("گزارشی در انتظار انتشار نیست.")
        return 0

    state = load_state()
    if state["slots"].get(key) and not manual:
        print(f"گزارش {key} قبلاً پردازش شده ({state['slots'][key]}).")
        return 0

    token = os.environ.get("TG_TOKEN", "")
    gkey = os.environ.get("GEMINI_API_KEY", "")
    if not token or not gkey:
        print("خطا: TG_TOKEN یا GEMINI_API_KEY تنظیم نشده است.")
        return 1

    end_ts = now.timestamp() + 300                      # فقط اخبار منتشرشده تا همین لحظه
    start_ts = now.timestamp() - WINDOW_HOURS * 3600    # و حداکثر ۲۴ ساعت اخیر
    cands, ok_feeds = collect(start_ts, end_ts)
    if ok_feeds < len(FEEDS) // 2:
        print(f"خطا: فقط {ok_feeds} از {len(FEEDS)} منبع در دسترس بود؛ بعداً دوباره تلاش می‌شود.")
        return 1

    cands = dedupe_and_verify(cands, [t["t"] for t in state["titles"]])
    print(f"نامزدهای نهایی: {len(cands)}")

    def mark(status):
        if not dry:
            state["slots"][key] = status
            save_state(state)

    if not cands:
        print("خبر مهمی پیدا نشد؛ گزارشی منتشر نمی‌شود.")
        mark("skipped")
        return 0

    with ThreadPoolExecutor(max_workers=6) as ex:
        texts = list(ex.map(article_text, cands))
    for c, t in zip(cands, texts):
        c["text"] = t
        print(f"  [{c['score']:>2}|{c['kind']}|✓{c['confirmations']}] {c['source']}: {c['title'][:70]} | {c['link']}")

    window = (f"{datetime.fromtimestamp(start_ts, TZ):%Y-%m-%d %H:%M} تا "
              f"{now:%Y-%m-%d %H:%M} به وقت تهران")
    raw_items = ask_gemini(gkey, cands, window)
    if raw_items is None:
        print("خطا: Gemini پاسخ معتبر نداد؛ چیزی منتشر نشد و بعداً دوباره تلاش می‌شود.")
        return 1

    items = validate(raw_items, cands)
    if not items:
        print("هیچ خبر معتبر و مهمی باقی نماند؛ گزارشی منتشر نمی‌شود.")
        mark("skipped")
        return 0

    msg, items = fit_message(items, slot)
    print("─" * 40 + "\n" + msg + "\n" + "─" * 40)
    if dry:
        print("حالت آزمایشی: ارسال و ذخیره‌ای انجام نشد.")
        return 0

    if not send_telegram(token, msg):
        print("خطا: ارسال به تلگرام ناموفق بود؛ بعداً دوباره تلاش می‌شود.")
        return 1

    state["slots"][key] = "sent"
    for it in items:
        state["titles"].append({"t": it["en_title"], "k": key})
    save_state(state)
    print(f"✅ گزارش {key} با {len(items)} خبر منتشر شد.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
