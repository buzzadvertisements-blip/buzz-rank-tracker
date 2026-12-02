<div dir="rtl">

# BUZZ Rank Tracker

מעקב דירוג במפות גוגל: בוחרים עסק ומילת חיפוש, האפליקציה סורקת רשת של נקודות סביב מרכז שבוחרים ומציגה באיזה מקום העסק מופיע בכל נקודה, מי המתחרים שמעליו, ואיך זה משתנה מסריקה לסריקה.

## איך זה עובד

האפליקציה רצה כולה בדפדפן. אין שרת משלה ואין בסיס נתונים:

- **הדירוגים** מגיעים מהממשק הרשמי של גוגל, Places API (New), בבקשת Text Search עם הטיה למיקום של כל נקודה ברשת.
- **הנתונים** (עסקים, סריקות, שמות מתחרים) נשמרים בדפדפן של המשתמש. מעבירים אותם למחשב אחר דרך "גיבוי והעברה" בהגדרות.
- **המפתח של גוגל** נשמר בדפדפן בלבד ונשלח רק לגוגל.
- **המפה** היא OpenStreetMap, בלי מפתח.

בלי מפתח האפליקציה עולה במצב הדגמה עם נתונים מדומים ומסומנים.

## מה צריך כדי לקבל דירוגים אמיתיים

מפתח גישה ל‑Google Maps Platform. שתי אפשרויות:

1. **מפתח הדגמה** (הכי מהיר, בלי כרטיס אשראי): <https://mapsplatform.google.com/maps-demo-key/>. יש לו מכסה יומית; כשהיא נגמרת הסריקה נעצרת ואפשר להמשיך אותה למחרת. גוגל מגדירה אותו לבדיקות ולא לשימוש קבוע.
2. **מפתח רגיל** מ‑Google Cloud עם חשבון חיוב. מפעילים בפרויקט את "Places API (New)", ומומלץ להגביל את המפתח ל‑API הזה בלבד ולכתובת האתר שבו האפליקציה מתארחת.

מדביקים את המפתח באפליקציה תחת "חיבור מפתח גוגל". האפליקציה בודקת אותו מול גוגל לפני השמירה.

## כמה זה עולה

| סוג בקשה | למה משמש | מה גוגל נותנת בחינם |
|---|---|---|
| Text Search Essentials (IDs Only) | הסריקה עצמה: בקשה אחת לכל נקודה (עד 3 בסריקה עמוקה) | ללא הגבלה |
| Text Search Pro / Place Details Pro | חיפוש העסק בשם, שמות וכתובות של מתחרים | 5,000 בחודש |
| Text Search Enterprise | שמות עם ציון ומספר ביקורות | 1,000 בחודש |

האפליקציה סופרת את הבקשות מהסוגים שאינם חינמיים ועוצרת בתקרה חודשית שקובעים בהגדרות (ברירת מחדל: 2,000 ו‑450). אי אפשר להגדיר תקרה מעל המכסה החינמית, כך שלא נוצר חיוב. שמות המתחרים של סריקה שלמה נפתרים בדרך כלל ב‑3 עד 12 בקשות. המונה מקומי לכל דפדפן, ולכן כשכמה אנשים משתמשים באותו מפתח מחלקים את התקרה ביניהם.

מקור המחירים: <https://developers.google.com/maps/billing-and-pricing/pricing>. גוגל מעדכנת אותם מדי פעם.

## דיוק

הדירוג הוא המקום של העסק ברשימה ש‑Places API מחזיר לחיפוש באזור הנקודה. זה קרוב למה שגולש רואה במפות גוגל, אבל לא תמיד זהה: גוגל מתאימה תוצאות אישית, והרשימה כאן אינה כוללת מודעות. עסקים ללא כתובת מוצגת (אזור שירות) נכללים בחיפוש.

לעסק ללא כתובת מוצגת הממשק של גוגל לא מחזיר נקודה על המפה, אבל הוא כן מחזיר את גבולות אזור השירות שלו. האפליקציה לוקחת את אמצע האזור, שהוא הנקודה שמפות גוגל עצמה מציגה לעסק כזה, והסריקה הראשונה נפתחת סביבו עם מרווח שמכסה את האזור בערך. זה קורה לבד כשמוסיפים את העסק, בלי בקשה נוספת לגוגל. עסק שנשמר לפני שהאפליקציה ידעה לעשות את זה מקבל את הנקודה בפעם הראשונה שפותחים אותו (בקשה אחת, בתוך הכמות החינמית). אזור שירות רחב מ‑500 ק"מ, למשל מדינה גדולה שלמה, לא מקבל נקודה: האמצע שלו לא אומר דבר, ובכל סריקה בוחרים עיר.

כשיש כמה עסקים דומים, הדרך המדויקת להוסיף עסק היא להדביק את הכתובת המלאה שלו משורת הכתובת של מפות גוגל: הקישור מכיל את המזהה המספרי של העסק, והאפליקציה בוחרת לפיו את העסק המדויק.

עסק שגוגל לא מחזירה לו לא נקודה ולא אזור שירות: בוחרים מרכז בסריקה (עיר, כתובת או לחיצה על המפה), או קובעים לו מיקום מהקישור המלא שלו במפות גוגל תחת "עריכת העסק". קישור מקוצר (כזה שמתקבל מכפתור השיתוף) אינו מכיל את הפרטים האלה.

## תנאי השימוש של גוגל

שתי נקודות שכדאי להכיר:

- לפי תנאי Google Maps Platform, תוכן שמגיע מ‑Places API אמור להיות מוצג על מפה של גוגל או בלי מפה, ולא לצד מפה אחרת. כרגע מפת הרקע היא OpenStreetMap, כי היא עובדת גם בלי מפתח. מי שמשתמש במפתח רגיל באופן קבוע צריך להחליף את שכבת הרקע למפת גוגל (Maps JavaScript API); השינוי מרוכז ב‑`assets/js/mapview.js`.
- מפתח ההדגמה מיועד לבדיקות ולהתנסות, לא לשימוש שוטף.

## אירוח

האפליקציה היא קבצים סטטיים, אז כל אחת מהאפשרויות עובדת:

- **GitHub Pages**: מפעילים Pages על הענף הראשי, תיקיית השורש.
- **Render או כל שרת פייתון**: `gunicorn app:app`. הקובץ `app.py` רק מגיש את הקבצים.
- **קובץ בודד**: `python3 tools/build_single.py` יוצר את `dist/buzz-rank-tracker.html`, שנפתח בלחיצה כפולה או מועלה לכל אחסון.

קישור לדוח משותף ("העתקת קישור לדוח") עובד רק כשהאפליקציה מתארחת בכתובת אינטרנט. הורדת תמונה והדפסה עובדות תמיד.

## פיתוח ובדיקות

<div dir="ltr">

```bash
node --test tests/core.test.js tests/i18n.test.js   # logic and interface text
pip install flask playwright && python3 tests/e2e.py # full run in a headless browser
python3 tools/build_single.py && python3 tests/bundle_smoke.py
```

</div>

בדיקת הקצה‑לקצה מפעילה שרת מקומי שמחקה את Places API, את אריחי המפה ואת חיפוש הכתובות (`tests/mock_server.py`), כך ששום בקשה לא יוצאת החוצה.

## מבנה

<div dir="ltr">

```
index.html              the page
assets/styles.css       styles (BUZZ brand: Rubik, black, yellow, turquoise)
assets/js/core.js       grid, rank statistics, competitors, demo data, share links
assets/js/places.js     Google Places API (New) client, pacing, retries, caps
assets/js/scanner.js    scan queue, resume, competitor-name lookup
assets/js/store.js      browser storage, settings, usage counters, backup
assets/js/mapview.js    map, rank discs, image export
assets/js/app.js        screens and state
assets/js/dialogs.js    key, business and settings dialogs
assets/js/i18n.js       Hebrew and English text
assets/vendor/leaflet   Leaflet 1.9.4 (BSD-2-Clause)
assets/fonts            Rubik (SIL Open Font License)
app.py                  static file server for Render and similar hosts
tools/build_single.py   single-file build
tests/                  unit tests, mock services, end-to-end test
```

</div>

</div>

---

## In English

BUZZ Rank Tracker is a local rank tracker for Google Maps. Pick a business and a search term; the app scans a grid of points around a centre you choose and shows where the business ranks at each point, who outranks it, and how that changes between scans.

It runs entirely in the browser. Ranks come from Google's Places API (New) Text Search with a location bias per grid point, using an ids-only field mask that Google does not bill. Business lookups and competitor names use the billed Pro and Enterprise tiers; the app counts those requests and stops at a monthly cap that cannot be set above Google's free allowance. Data lives in the browser (IndexedDB), the key in `localStorage`, and nothing is sent anywhere except Google and the map tile server.

Google's API returns no map point for a business that shows no address (most service-area businesses), but it does return the bounds of the business's service area. The app takes the middle of that area, which is the point Google Maps itself shows for such a business, and the first scan opens around it with a spacing that roughly covers the area. This happens by itself when the business is added, with no extra request to Google. A business saved before the app could do this gets its point the first time it is opened (one request, within the free amount). A service area wider than 500 km, a whole large country for instance, gets no point: its middle says nothing, and a city is chosen for each scan.

When several businesses look alike, the most exact way to add one is to paste the full address from the Google Maps address bar: the link carries the business's numeric id, and the app picks the exact business by it. A business Google gives neither a point nor a service area gets a centre chosen per scan (a city, an address or a click on the map), or a lasting location from its full Maps link under "Edit business". Short share links do not contain these details.

Without a key the app opens in a clearly labelled demo mode. To get real ranks, paste a Google Maps Platform key: a no-card demo key from <https://mapsplatform.google.com/maps-demo-key/> or a standard Cloud key with "Places API (New)" enabled.

Two notes on Google's terms: Places content is meant to be shown on a Google map or with no map, not beside another map. The base map here is OpenStreetMap because it works without a key; for regular use with a standard key, swap the base layer in `assets/js/mapview.js` for Google's (Maps JavaScript API). And Google's demo key is meant for testing, not ongoing use.

Host it on GitHub Pages, on Render (`gunicorn app:app`), or build one self-contained file with `python3 tools/build_single.py`.

The earlier version of this project scraped Google Maps with a headless browser on the server. It is in the git history before the commit that introduced this README.
