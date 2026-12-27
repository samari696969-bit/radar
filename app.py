from flask import Flask, request, jsonify, render_template
from pathlib import Path
from datetime import datetime, timezone
from threading import Lock
import json
import os

app = Flask(__name__)
DATA_FILE = Path("radar_data.json")
DATA_LOCK = Lock()
ADMIN_TOKEN = os.getenv("RADAR_ADMIN_TOKEN", "")

DISTRICTS = {
    "Центральный ФО": [
        "Белгородская область", "Брянская область", "Владимирская область",
        "Воронежская область", "Ивановская область", "Калужская область",
        "Костромская область", "Курская область", "Липецкая область",
        "Московская область", "Орловская область", "Рязанская область",
        "Смоленская область", "Тамбовская область", "Тверская область",
        "Тульская область", "Ярославская область", "Москва"
    ],
    "Южный ФО": [
        "Адыгея", "Калмыкия", "Краснодарский край", "Астраханская область",
        "Волгоградская область", "Ростовская область"
    ],
    "Северо-Кавказский ФО": [
        "Дагестан", "Ингушетия", "Кабардино-Балкария",
        "Карачаево-Черкесия", "Северная Осетия", "Чечня",
        "Ставропольский край"
    ],
    "Северо-Западный ФО": [
        "Карелия", "Коми", "Архангельская область", "Вологодская область",
        "Калининградская область", "Ленинградская область",
        "Мурманская область", "Новгородская область", "Псковская область",
        "Санкт-Петербург", "Ненецкий автономный округ"
    ]
}

LEVELS = {
    "none": {"label": "Ничего нет", "color": "#78818f"},
    "all_clear": {"label": "Отбой", "color": "#299b72"},
    "drone": {"label": "Беспилотная опасность", "color": "#e4c34d"},
    "missile": {"label": "Ракетная опасность", "color": "#d94b52"}
}

def utc_now():
    return datetime.now(timezone.utc).isoformat()

def load_data():
    if not DATA_FILE.exists():
        return {"statuses": {}, "events": []}
    try:
        return json.loads(DATA_FILE.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {"statuses": {}, "events": []}

def save_data(data):
    temp = DATA_FILE.with_suffix(".tmp")
    temp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    temp.replace(DATA_FILE)

def all_regions():
    return {name: district for district, names in DISTRICTS.items() for name in names}

def authorized():
    supplied = request.headers.get("X-Admin-Token", "")
    return bool(ADMIN_TOKEN) and supplied == ADMIN_TOKEN

@app.get("/")
def index():
    return render_template("index.html")

@app.get("/api/config")
def config():
    return jsonify({"districts": DISTRICTS, "levels": LEVELS})

@app.get("/api/status")
def status():
    with DATA_LOCK:
        data = load_data()
    return jsonify({"statuses": data["statuses"], "updated": utc_now()})

@app.get("/api/events")
def events():
    with DATA_LOCK:
        data = load_data()
    return jsonify(data["events"][:100])

@app.post("/api/update")
def update_status():
    if not authorized():
        return jsonify({"error": "Неверный или не задан RADAR_ADMIN_TOKEN"}), 403
    body = request.get_json(silent=True) or {}
    region = str(body.get("region", "")).strip()
    level = str(body.get("level", "")).strip()
    title = str(body.get("title", "")).strip()[:180]
    details = str(body.get("details", "")).strip()[:1200]
    source = str(body.get("source", "")).strip()[:160]
    source_url = str(body.get("source_url", "")).strip()[:500]

    if region not in all_regions():
        return jsonify({"error": "Регион не входит в выбранные округа"}), 400
    if level not in LEVELS:
        return jsonify({"error": "Неизвестный уровень статуса"}), 400
    if not title or not source:
        return jsonify({"error": "Заполните заголовок и источник"}), 400
    if source_url and not source_url.startswith(("https://", "http://")):
        return jsonify({"error": "Ссылка должна начинаться с http:// или https://"}), 400

    item = {
        "region": region, "district": all_regions()[region],
        "level": level, "title": title, "details": details,
        "source": source, "source_url": source_url, "updated": utc_now()
    }
    with DATA_LOCK:
        data = load_data()
        data["statuses"][region] = item
        data["events"].insert(0, item)
        data["events"] = data["events"][:500]
        save_data(data)
    return jsonify({"success": True, "entry": item})

@app.post("/api/reset")
def reset_status():
    if not authorized():
        return jsonify({"error": "Неверный или не задан RADAR_ADMIN_TOKEN"}), 403
    body = request.get_json(silent=True) or {}
    region = str(body.get("region", "")).strip()
    if region not in all_regions():
        return jsonify({"error": "Неизвестный регион"}), 400
    with DATA_LOCK:
        data = load_data()
        data["statuses"].pop(region, None)
        save_data(data)
    return jsonify({"success": True})

if __name__ == "__main__":
    app.run(host="127.0.0.1", port=5000, debug=False)
