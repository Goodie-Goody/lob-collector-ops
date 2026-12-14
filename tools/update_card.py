#!/usr/bin/env python3
"""Update the Hugging Face dataset card (README.md) for the v2 data.

Keeps the existing card and adds (or replaces) one section between the
markers below, and sets the licence in the card's header to CC BY-NC-SA 4.0
(non-commercial, share-alike, attribution), the terms Binance itself uses for
its own published market data.

  ~/collector/venv/bin/python ~/ops/tools/update_card.py --dry-run   # print the new card
  ~/collector/venv/bin/python ~/ops/tools/update_card.py             # upload it
"""
import argparse
import re
import sys
from pathlib import Path

from huggingface_hub import HfApi, hf_hub_download

REPO = "Goooddy/crypto-lob-stream"
TOKEN = Path.home() / "collector" / "hf_token"
START, END = "<!-- v2 start -->", "<!-- v2 end -->"
CONTACT = "drkalugoodness@gmail.com"

SECTION = f"""{START}
## v2: daily multi-exchange data (from 20 Aug 2026, updated every day)

**Layout:** `v2/<table>/<exchange>/<asset>/<YYYY-MM-DD>.parquet`, one zstd-compressed
Parquet file per series per UTC day, rows sorted by our receive time `timestamp_ms`;
`exchange_ts` is the exchange's own timestamp where the feed has one.

| Table | What it holds |
|---|---|
| `depth` | order-book updates (one row per price level; quantity 0 removes the level) with update ids |
| `snapshots` | full order books taken on every connect, reconnect and resync |
| `trades` | every trade, with the aggressor side |
| `gaps` | sequence breaks the collector detected (each followed by a fresh snapshot) |
| `connections` | every connect and disconnect, with the reason |
| `funding`, `funding_settlements`, `open_interest`, `liquidations` | futures feeds only |

**Exchanges and assets (41 series):** Binance spot (BTC, ETH, SOL, XRP, DOGE, LINK, AVAX,
DOT, LTC, ADA vs USDT), Binance USDT-M futures (BTC, ETH, SOL), Bybit spot (BTC, ETH, SOL,
XRP, DOGE, LINK, ADA), Bybit linear (BTC, ETH, SOL), OKX spot (BTC, ETH, SOL, XRP, DOGE),
OKX swap (BTC, ETH, SOL), Coinbase (BTC, ETH, SOL, XRP, DOGE vs USD) and Kraken (BTC, ETH,
SOL, XRP, DOGE vs USD). Some series start later than others; the coverage files say when.

**Data quality, every day:** `v2/coverage/<YYYY-MM-DD>.csv` reports for each order-book series,
measured on the exchange's own clock:
* `available_pct`, `outages`, `longest_outage_s`: real gaps, where the stream broke and came back
  with a fresh snapshot, a sequence gap or a reconnect, or went silent for 5+ minutes;
* `quiet_s`: seconds when the book did not change, so the exchange sent nothing (not missing);
* `delay_p99_s`, `delay_max_s`: how late messages arrived (late is not lost).

Known incidents are listed below and are never hidden or patched over.

**Rebuilding the book:** use [crypto-lob-stream](https://pypi.org/project/crypto-lob-stream/)
(`reconstruct`), or apply each snapshot, then the updates in order, checking update ids.

**Known incidents (v2):**
* 12 Dec 2026 ~17:45 to 13 Dec 02:39 UTC: Bybit spot not captured (a subscription limit, fixed).
* Gaps of a few seconds when an exchange drops the connection (OKX about three times a day);
  each is listed as an outage in that day's coverage file.

## Source, licence and takedown

This dataset is recorded from the **public market-data streams** of Binance, Bybit, OKX,
Coinbase and Kraken by an independent researcher. It is **not affiliated with, endorsed by or
provided by any exchange**. The exchanges and their licensors own their market data; it is
shared here **free of charge for non-commercial research and education only**, under
**CC BY-NC-SA 4.0**, with attribution to the exchange each file comes from. It must not be
sold or used to offer a paid data service.

**Takedown:** if you represent an exchange or other rights holder and want any data removed,
email **{CONTACT}** and it will be taken down promptly, without argument.
{END}"""


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()
    token = TOKEN.read_text().strip()
    card = Path(hf_hub_download(REPO, "README.md", repo_type="dataset", token=token)).read_text()
    if START in card and END in card:
        card = card[:card.index(START)] + SECTION + card[card.index(END) + len(END):]
    else:
        card = card.rstrip() + "\n\n" + SECTION + "\n"
    # licence in the YAML header
    if card.startswith("---"):
        head_end = card.index("---", 3)
        head = card[:head_end]
        if re.search(r"^license:.*$", head, flags=re.M):
            head = re.sub(r"^license:.*$", "license: cc-by-nc-sa-4.0", head, flags=re.M)
        else:
            head = head.rstrip("\n") + "\nlicense: cc-by-nc-sa-4.0\n"
        card = head + card[head_end:]
    if a.dry_run:
        print(card)
        return
    HfApi(token=token).upload_file(path_or_fileobj=card.encode(), path_in_repo="README.md",
                                   repo_id=REPO, repo_type="dataset",
                                   commit_message="Dataset card: v2 layout, quality reports, licence and takedown")
    print("dataset card updated")


if __name__ == "__main__":
    sys.exit(main())
