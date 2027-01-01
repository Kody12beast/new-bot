"""Solana new-coin bot. Discovery: DexScreener + PumpPortal. Swaps: Jupiter.
Paper trading unless DRY_RUN=false. Rules live in rules.toml."""
import asyncio, base64, json, logging, os, time, tomllib
from datetime import date
from pathlib import Path

import aiohttp
import websockets
from dotenv import load_dotenv
from solders.keypair import Keypair
from solders.message import to_bytes_versioned
from solders.transaction import VersionedTransaction

load_dotenv()
RULES = tomllib.loads(Path("rules.toml").read_text())
ENTRY, TRADE, EXIT = RULES["entry"], RULES["trade"], RULES["exit"]

DRY_RUN = os.getenv("DRY_RUN", "true").strip().lower() != "false"
API_KEY = os.environ["JUPITER_API_KEY"]
RPC_URL = os.getenv("RPC_URL") or "https://api.mainnet-beta.solana.com"
KEY = None if DRY_RUN else Keypair.from_base58_string(os.environ["PRIVATE_KEY"])

SOL = "So11111111111111111111111111111111111111112"
JUP = "https://api.jup.ag/swap/v2"
DEX = "https://api.dexscreener.com"
DEX_WS = "wss://api.dexscreener.com/token-profiles/latest/v1"
PUMP_WS = "wss://pumpportal.fun/api/data"
# Token-2022 features that can trap or drain a holder
BAD_EXTENSIONS = {"transferFeeConfig", "transferHook", "permanentDelegate",
                  "defaultAccountState", "nonTransferable", "pausableConfig"}
log = logging.getLogger("bot")


def passes(pairs):
    """Entry rules, using DexScreener data for one token."""
    born = min((p["pairCreatedAt"] for p in pairs if p.get("pairCreatedAt")), default=0)
    p = max(pairs, key=lambda x: (x.get("liquidity") or {}).get("usd") or 0)
    m5 = p.get("txns", {}).get("m5", {})
    buys, sells = m5.get("buys", 0), m5.get("sells", 0)
    cap = p.get("marketCap") or p.get("fdv") or 0
    change = p.get("priceChange", {}).get("m5", 0)
    return (
        (time.time() - born / 1000) / 60 <= ENTRY["max_age_minutes"]
        and ((p.get("liquidity") or {}).get("usd") or 0) >= ENTRY["min_liquidity_usd"]
        and ENTRY["min_market_cap_usd"] <= cap <= ENTRY["max_market_cap_usd"]
        and p.get("volume", {}).get("m5", 0) >= ENTRY["min_volume_5m_usd"]
        and buys >= ENTRY["min_buys_5m"]
        and buys >= sells * ENTRY["min_buy_sell_ratio"]
        and ENTRY["min_price_change_5m_pct"] <= change <= ENTRY["max_price_change_5m_pct"]
    )


def exit_reason(pos, value):
    change = (value / pos["cost"] - 1) * 100
    if change <= -EXIT["stop_loss_pct"]:
        return "stop loss"
    if change >= EXIT["take_profit_pct"]:
        return "take profit"
    armed = pos["peak"] >= pos["cost"] * (1 + EXIT["trailing_activate_pct"] / 100)
    if armed and value <= pos["peak"] * (1 - EXIT["trailing_stop_pct"] / 100):
        return "trailing stop"
    if time.time() - pos["opened"] > EXIT["max_hold_minutes"] * 60:
        return "max hold time"
    return None


class Limiter:
    def __init__(self, per_second):
        self.gap, self.next, self.lock = 1 / per_second, 0.0, asyncio.Lock()

    async def wait(self):
        async with self.lock:
            await asyncio.sleep(max(0, self.next - time.monotonic()))
            self.next = time.monotonic() + self.gap


class Bot:
    def __init__(self, http):
        self.http = http
        self.watch, self.skip = {}, set()  # mint -> first seen
        self.jup_limit = Limiter(TRADE["jupiter_requests_per_second"])
        self.dex_limit = Limiter(4)
        self.file = Path("state_paper.json" if DRY_RUN else "state_live.json")
        self.state = {"positions": {}, "traded": [], "day": "", "buys": 0, "pnl": 0.0}
        if self.file.exists():
            self.state.update(json.loads(self.file.read_text()))

    def save(self):
        tmp = self.file.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.state, indent=2))
        tmp.replace(self.file)

    # ---------- network ----------
    async def get(self, url, **kw):
        async with self.http.get(url, **kw) as r:
            r.raise_for_status()
            return await r.json()

    async def rpc(self, method, params):
        body = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
        async with self.http.post(RPC_URL, json=body) as r:
            r.raise_for_status()
            data = await r.json()
        if "error" in data:
            raise RuntimeError(data["error"])
        return data["result"]

    async def order(self, sell_mint, buy_mint, amount, taker=None):
        await self.jup_limit.wait()
        params = {"inputMint": sell_mint, "outputMint": buy_mint, "amount": str(amount)}
        if taker:
            params["taker"] = taker
        return await self.get(f"{JUP}/order", params=params, headers={"x-api-key": API_KEY})

    async def swap(self, sell_mint, buy_mint, amount):
        """Returns the amount received. Paper mode only quotes."""
        if DRY_RUN:
            return int((await self.order(sell_mint, buy_mint, amount))["outAmount"])
        order = await self.order(sell_mint, buy_mint, amount, str(KEY.pubkey()))
        if not order.get("transaction"):
            raise RuntimeError(order.get("errorMessage", "no transaction"))
        tx = VersionedTransaction.from_bytes(base64.b64decode(order["transaction"]))
        msg = tx.message
        signers = list(msg.account_keys)[:msg.header.num_required_signatures]
        sigs = list(tx.signatures)
        sigs[signers.index(KEY.pubkey())] = KEY.sign_message(to_bytes_versioned(msg))
        signed = VersionedTransaction.populate(msg, sigs)
        body = {"signedTransaction": base64.b64encode(bytes(signed)).decode(),
                "requestId": order["requestId"]}
        async with self.http.post(f"{JUP}/execute", json=body, headers={"x-api-key": API_KEY},
                                  timeout=aiohttp.ClientTimeout(total=60)) as r:
            r.raise_for_status()
            result = await r.json()
        if result["status"] != "Success":
            raise RuntimeError(f"{result.get('error')} {result.get('signature')}")
        log.info("tx https://solscan.io/tx/%s", result["signature"])
        return int(result.get("totalOutputAmount") or result["outputAmountResult"])

    async def balance(self, mint):
        res = await self.rpc("getTokenAccountsByOwner", [
            str(KEY.pubkey()), {"mint": mint},
            {"encoding": "jsonParsed", "commitment": "confirmed"}])
        return sum(int(a["account"]["data"]["parsed"]["info"]["tokenAmount"]["amount"])
                   for a in res["value"])

    # ---------- discovery ----------
    def add(self, mint):
        if mint and mint not in self.skip and mint not in self.state["traded"]:
            self.watch.setdefault(mint, time.time())

    async def listen(self, url, subscribe=None):
        while True:
            try:
                async with websockets.connect(url, max_size=8_000_000) as ws:
                    if subscribe:
                        await ws.send(json.dumps({"method": subscribe}))
                    async for raw in ws:
                        msg = json.loads(raw)
                        for item in msg.get("data", [msg]):
                            if subscribe or item.get("chainId") == "solana":
                                self.add(item.get("mint") or item.get("tokenAddress"))
            except Exception as e:
                log.warning("feed %s: %s", url, e)
            await asyncio.sleep(3)

    async def poll_profiles(self):
        """Backup in case the DexScreener stream drops."""
        while True:
            try:
                for item in await self.get(f"{DEX}/token-profiles/latest/v1"):
                    if item.get("chainId") == "solana":
                        self.add(item.get("tokenAddress"))
            except Exception as e:
                log.warning("profiles: %s", e)
            await asyncio.sleep(5)

    # ---------- buying ----------
    def can_buy(self):
        today = date.today().isoformat()
        if self.state["day"] != today:
            self.state.update(day=today, buys=0, pnl=0.0)
        return (len(self.state["positions"]) < TRADE["max_open_positions"]
                and self.state["buys"] < TRADE["max_buys_per_day"]
                and self.state["pnl"] > -TRADE["max_daily_loss_sol"])

    async def safety_problem(self, mint):
        account = await self.rpc("getAccountInfo", [mint, {"encoding": "jsonParsed"}])
        info = account["value"]["data"]["parsed"]["info"]
        if ENTRY["require_mint_revoked"] and info.get("mintAuthority"):
            return "mint authority still active"
        if ENTRY["require_freeze_revoked"] and info.get("freezeAuthority"):
            return "freeze authority still active"
        if BAD_EXTENSIONS & {e["extension"] for e in info.get("extensions", [])}:
            return "risky token extension"
        lamports = int(TRADE["buy_amount_sol"] * 1e9)
        tokens = (await self.order(SOL, mint, lamports))["outAmount"]
        back = int((await self.order(mint, SOL, tokens))["outAmount"])
        loss = (1 - back / lamports) * 100
        if loss > ENTRY["max_roundtrip_loss_pct"]:
            return f"buy+sell would lose {loss:.1f}%"
        return None

    async def try_buy(self, mint, symbol):
        self.watch.pop(mint, None)
        self.skip.add(mint)
        try:
            problem = await self.safety_problem(mint)
        except Exception as e:
            problem = f"could not verify ({e})"  # unverified = don't buy
        if problem:
            log.info("skip %s: %s", symbol, problem)
            return
        self.state["traded"].append(mint)
        self.save()
        lamports = int(TRADE["buy_amount_sol"] * 1e9)
        try:
            tokens = await self.swap(SOL, mint, lamports)
        except Exception as e:
            log.warning("buy %s unconfirmed: %s", symbol, e)
            if DRY_RUN:
                return
            await asyncio.sleep(10)
            tokens = await self.balance(mint)  # it may have landed anyway
            if not tokens:
                return
        self.state["positions"][mint] = {"symbol": symbol, "tokens": tokens, "cost": lamports,
                                         "peak": lamports, "opened": time.time()}
        self.state["buys"] += 1
        self.save()
        log.info("BOUGHT %s %s", symbol, mint)

    async def scan(self):
        while True:
            try:
                cutoff = time.time() - ENTRY["max_age_minutes"] * 60
                self.watch = {m: t for m, t in self.watch.items() if t > cutoff}
                mints = list(self.watch)
                for i in range(0, len(mints), 30):
                    batch = mints[i:i + 30]
                    await self.dex_limit.wait()
                    pairs = await self.get(f"{DEX}/tokens/v1/solana/{','.join(batch)}")
                    for mint in batch:
                        own = [p for p in pairs if p["baseToken"]["address"] == mint]
                        if own and passes(own) and self.can_buy():
                            await self.try_buy(mint, own[0]["baseToken"]["symbol"])
            except Exception as e:
                log.warning("scan: %s", e)
            await asyncio.sleep(1)

    # ---------- selling ----------
    async def sell(self, mint, pos, reason):
        tokens = pos["tokens"]
        if not DRY_RUN:
            tokens = await self.balance(mint)
            if not tokens:
                if time.time() - pos["opened"] > 60:  # sold by hand in Phantom
                    log.info("%s is no longer in the wallet", pos["symbol"])
                    self.state["positions"].pop(mint, None)
                    self.save()
                return
        proceeds = await self.swap(mint, SOL, tokens)
        pnl = (proceeds - pos["cost"]) / 1e9
        self.state["pnl"] += pnl
        self.state["positions"].pop(mint, None)
        self.save()
        log.info("SOLD %s (%s) %+.4f SOL", pos["symbol"], reason, pnl)

    async def manage(self):
        while True:
            for mint, pos in list(self.state["positions"].items()):
                try:
                    # what Jupiter would actually pay for the bag right now
                    value = int((await self.order(mint, SOL, pos["tokens"]))["outAmount"])
                    pos["fails"] = 0
                    if value > pos["peak"]:
                        pos["peak"] = value
                        self.save()
                    reason = exit_reason(pos, value)
                    if reason:
                        await self.sell(mint, pos, reason)
                except Exception as e:
                    log.warning("position %s: %s", pos["symbol"], e)
                    pos["fails"] = pos.get("fails", 0) + 1
                    old = time.time() - pos["opened"] > EXIT["max_hold_minutes"] * 60
                    if pos["fails"] >= 50 and old:
                        log.error("no route for %s, writing it off", pos["symbol"])
                        self.state["pnl"] -= pos["cost"] / 1e9
                        self.state["positions"].pop(mint, None)
                        self.save()
            await asyncio.sleep(0.2)


async def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s",
                        handlers=[logging.StreamHandler(), logging.FileHandler("bot.log")])
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10)) as http:
        bot = Bot(http)
        log.info("running in %s mode", "PAPER" if DRY_RUN else "LIVE")
        await asyncio.gather(bot.listen(DEX_WS), bot.listen(PUMP_WS, "subscribeMigration"),
                             bot.poll_profiles(), bot.scan(), bot.manage())


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
