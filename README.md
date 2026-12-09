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

המגמה וההשוואה "מול הסריקה הקודמת" מחושבות רק בין סריקות של אותה מילת חיפוש על אותה רשת: אותו מרכז, אותו גודל, אותו מרווח, אותו רדיוס ואותו עומק. דירוג ממוצע סביב עיר אחת לא אומר דבר על הדירוג סביב עיר אחרת.

### איפה העסק נמצא

לעסק עם כתובת מוצגת גוגל מחזירה את הנקודה המדויקת שלו, והאפליקציה משתמשת בה.

לעסק ללא כתובת מוצגת (אזור שירות) גוגל לא מפרסמת מיקום בשום מקום: לא בממשק שלה ולא במפות גוגל. מה שהיא כן מחזירה הוא גבולות אזור השירות. האפליקציה לוקחת את אמצע האזור, שהוא הנקודה שמפות גוגל עצמה מציגה לעסק כזה (המספרים `!3d…!4d…` בקישור שלו), והסריקה הראשונה נפתחת סביבו עם מרווח שמכסה את האזור בערך. זה קורה לבד כשמוסיפים את העסק, בלי בקשה נוספת לגוגל. עסק שנשמר לפני שהאפליקציה ידעה לעשות את זה מקבל את הנקודה בפעם הראשונה שפותחים אותו (בקשה אחת, בתוך הכמות החינמית).

אזור שירות רחב מ‑250 ק"מ, למשל מדינה שלמה, לא מקבל נקודה: האמצע שלו לא אומר דבר על העסק. האמצע של "כל ישראל" (426 ק"מ) נופל בהרים שמדרום לחברון. במקרה כזה, וגם בכל עסק אחר בלי כתובת מוצגת, אפשר לקבוע לעסק את המקום האמיתי שלו פעם אחת: תחת "עריכת העסק" כותבים כתובת או שם של יישוב (החיפוש הוא של OpenStreetMap, בחינם), או בטופס הסריקה בוחרים מרכז ולוחצים "לשמור את המרכז הזה כמיקום של העסק". מי שלא קובע מיקום בוחר עיר בכל סריקה.

שימו לב: המספרים שמופיעים אחרי `@` בכתובת של מפות גוגל הם מרכז המפה באותו רגע, לא מיקום העסק. הם משתנים כשמזיזים את המפה, והאפליקציה לא לוקחת אותם כמיקום של עסק.

כשיש כמה עסקים דומים, הדרך המדויקת להוסיף עסק היא להדביק את הכתובת המלאה שלו משורת הכתובת של מפות גוגל: הקישור מכיל את המזהה המספרי של העסק, והאפליקציה בוחרת לפיו את העסק המדויק.

עסק שגוגל לא מחזירה לו לא נקודה ולא אזור שירות: בוחרים מרכז בסריקה (עיר, כתובת או לחיצה על המפה), או קובעים לו מיקום תחת "עריכת העסק": כתובת, שם של יישוב, או הקישור המלא שלו במפות גוגל. קישור מקוצר (כזה שמתקבל מכפתור השיתוף) אינו מכיל את הפרטים האלה.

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

## עדכון גרסה

לשונית שנשארת פתוחה ימים ממשיכה להריץ את הקבצים שטענה, וכך גם לשונית שהדפדפן משחזר מהזיכרון שלו. כדי שתיקון שפורסם יגיע לכולם, האפליקציה שואלת את השרת איזו גרסה מפורסמת (בקשה קטנה אחת: בפתיחה, בחזרה ללשונית, ופעם ב‑15 דקות) ומתרעננת לבד כשהיא מאחור. היא עושה את זה רק כשלא הולך לאיבוד דבר ולא מפריעים לאף אחד: בפתיחה, בחזרה ללשונית או כשהלשונית מוסתרת, ואף פעם לא באמצע סריקה, טופס או חלון פתוח. במצב כזה מופיע פס עם כפתור "רענון". אחרי הרענון חוזרים לאותו עסק ולאותה סריקה.

הגרסה היא חותם שמחושב מתוכן הקבצים עצמם, כך שאי אפשר לשכוח להעלות אותה. לפני כל פרסום מריצים:

<div dir="ltr">

```bash
python3 tools/stamp_version.py
```

</div>

הפקודה כותבת את החותם ל‑`assets/js/version.js` ול‑`index.html` (גם כ‑`?v=…` על כל קובץ, כדי שדף חדש לא יריץ קובץ ישן מהזיכרון של הדפדפן). הבדיקות נכשלות כשהחותם לא מעודכן. בקובץ הבודד אין בדיקת גרסה, כי אין לו שרת לשאול.

## פיתוח ובדיקות

<div dir="ltr">

```bash
python3 tools/stamp_version.py                        # after any change to index.html or assets/
node --test tests/*.test.js                           # logic, interface text, version stamp, update check
pip install flask playwright && python3 tests/e2e.py  # full run in a headless browser
python3 tools/build_single.py && python3 tests/bundle_smoke.py
```

</div>

בדיקת הקצה‑לקצה מפעילה שרת מקומי שמחקה את Places API, את אריחי המפה ואת חיפוש הכתובות (`tests/mock_server.py`), כך ששום בקשה לא יוצאת החוצה.

## מבנה

<div dir="ltr">

```
index.html              the page
assets/styles.css       styles (BUZZ brand: Rubik, black, yellow, turquoise)
assets/js/version.js    the version stamp of the published files (written by tools/stamp_version.py)
assets/js/core.js       grid, rank statistics, competitors, demo data, share links
assets/js/update.js     asks the server which version is published; an open tab reloads when it is behind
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
tools/stamp_version.py  writes the version stamp; run before every release
tests/                  unit tests, mock services, end-to-end test
```

</div>

</div>

---

## In English

BUZZ Rank Tracker is a local rank tracker for Google Maps. Pick a business and a search term; the app scans a grid of points around a centre you choose and shows where the business ranks at each point, who outranks it, and how that changes between scans.

It runs entirely in the browser. Ranks come from Google's Places API (New) Text Search with a location bias per grid point, using an ids-only field mask that Google does not bill. Business lookups and competitor names use the billed Pro and Enterprise tiers; the app counts those requests and stops at a monthly cap that cannot be set above Google's free allowance. Data lives in the browser (IndexedDB), the key in `localStorage`, and nothing is sent anywhere except Google and the map tile server.

For a business with a displayed address Google returns its exact point, and the app uses it. For a business that shows no address (most service-area businesses) Google publishes no location anywhere, neither in its API nor in Google Maps. What it does return is the bounds of the business's service area. The app takes the middle of that area, which is the point Google Maps itself shows for such a business (the `!3d…!4d…` numbers in its link), and the first scan opens around it with a spacing that roughly covers the area. This happens by itself when the business is added, with no extra request to Google. A business saved before the app could do this gets its point the first time it is opened (one request, within the free amount).

A service area wider than 250 km, a whole country for instance, gets no point: its middle says nothing about the business. The middle of "all of Israel" (426 km) is in the hills south of Hebron. For such a business, and for any other business with no displayed address, its real place can be set once: under "Edit business" type an address or a town name (looked up with OpenStreetMap's search, free), or in the new-scan form choose a centre and click "Keep this centre as the business's location". Otherwise a city is chosen for each scan. Note that the numbers after `@` in a Google Maps address are the middle of the map at that moment, not the business's location; the app never takes them for a business's point.

When several businesses look alike, the most exact way to add one is to paste the full address from the Google Maps address bar: the link carries the business's numeric id, and the app picks the exact business by it. A business Google gives neither a point nor a service area gets a centre chosen per scan (a city, an address or a click on the map), or a lasting location under "Edit business": an address, a town name, or its full Maps link. Short share links do not contain these details.

The trend and the "since the previous scan" figure compare only scans of the same search term over the same grid: same centre, size, spacing, radius and depth. An average rank around one town says nothing about the average around another.

Without a key the app opens in a clearly labelled demo mode. To get real ranks, paste a Google Maps Platform key: a no-card demo key from <https://mapsplatform.google.com/maps-demo-key/> or a standard Cloud key with "Places API (New)" enabled.

Two notes on Google's terms: Places content is meant to be shown on a Google map or with no map, not beside another map. The base map here is OpenStreetMap because it works without a key; for regular use with a standard key, swap the base layer in `assets/js/mapview.js` for Google's (Maps JavaScript API). And Google's demo key is meant for testing, not ongoing use.

Host it on GitHub Pages, on Render (`gunicorn app:app`), or build one self-contained file with `python3 tools/build_single.py`.

A tab left open for days, or one the browser restores from its own cache, keeps running the files it loaded. So the hosted app asks its server which version is published (one small request: on opening, on coming back to the tab, and every 15 minutes) and reloads itself when it is behind, but only when nothing would be lost: never during a scan, a half-filled form or an open dialog, where a bar with a "Reload" button appears instead. After the reload it returns to the same business and scan. The version is a stamp computed from the content of the shipped files; run `python3 tools/stamp_version.py` before every release (the tests fail when the stamp is out of date).

The earlier version of this project scraped Google Maps with a headless browser on the server. It is in the git history before the commit that introduced this README.
