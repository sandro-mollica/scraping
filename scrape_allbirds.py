"""Scrape full Allbirds product catalog with prices via Shopify's public
products.json endpoint, using Scrapling as the HTTP fetcher."""

import csv
import time

from scrapling.fetchers import Fetcher

BASE_URL = "https://www.allbirds.com/products.json"
OUTPUT_CSV = "allbirds_catalog.csv"
PAGE_LIMIT = 250  # Shopify max per page


def fetch_page(page: int):
    url = f"{BASE_URL}?limit={PAGE_LIMIT}&page={page}"
    resp = Fetcher.get(url, retries=3)
    if resp.status != 200:
        raise RuntimeError(f"HTTP {resp.status} on page {page}")
    return resp.json()["products"]


def main():
    rows = []
    page = 1
    seen_ids = set()

    while True:
        products = fetch_page(page)
        if not products:
            break

        new_on_page = 0
        for p in products:
            if p["id"] in seen_ids:
                continue  # Shopify repeats last page past the end
            seen_ids.add(p["id"])
            new_on_page += 1

            variants = p.get("variants", [])
            prices = [float(v["price"]) for v in variants if v.get("price")]
            compare_prices = [
                float(v["compare_at_price"])
                for v in variants
                if v.get("compare_at_price")
            ]
            min_price = min(prices) if prices else ""
            max_price = max(prices) if prices else ""
            compare_at = max(compare_prices) if compare_prices else ""
            available = any(v.get("available") for v in variants)

            rows.append(
                {
                    "id": p["id"],
                    "title": p["title"],
                    "vendor": p.get("vendor", ""),
                    "product_type": p.get("product_type", ""),
                    "handle": p["handle"],
                    "url": f"https://www.allbirds.com/products/{p['handle']}",
                    "price_min": min_price,
                    "price_max": max_price,
                    "compare_at_price": compare_at,
                    "currency": "USD",
                    "available": available,
                    "num_variants": len(variants),
                    "created_at": p.get("created_at", ""),
                    "updated_at": p.get("updated_at", ""),
                }
            )

        print(f"Page {page}: {len(products)} products, {new_on_page} new (total {len(rows)})")

        if new_on_page == 0:
            break

        page += 1
        time.sleep(0.5)  # be polite

    if not rows:
        print("No products found.")
        return

    fieldnames = list(rows[0].keys())
    with open(OUTPUT_CSV, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

    print(f"Saved {len(rows)} products to {OUTPUT_CSV}")


if __name__ == "__main__":
    main()
