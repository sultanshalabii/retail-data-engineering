import json
from pathlib import Path

from flask import Flask, jsonify

app = Flask(__name__)

BASE_DIR = Path(__file__).resolve().parents[1]

PRODUCTS_FILE = (
    BASE_DIR / "data" / "source" / "reference" / "products.json"
)


@app.route("/api/products", methods=["GET"])
def get_products():
    with open(PRODUCTS_FILE, encoding="utf-8") as file:
        products = json.load(file)

    return jsonify(products)


@app.route("/health", methods=["GET"])
def health():
    return jsonify({"status": "healthy"})


if __name__ == "__main__":
    app.run(host="127.0.0.1", port=5000, debug=False)