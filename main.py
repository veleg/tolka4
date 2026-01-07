import asyncio
import ccxt.pro as ccxt
import random
import math
from math import floor

# ================== НАСТРОЙКИ ==================
SYMBOL = "TON/USDT:USDT"
# SIM_DIRECTION = "LONG"  # LONG / SHORT
SIM_DIRECTION = "SHORT"  # LONG / SHORT

ACCOUNTS = [
    {
        "name": "ACC1",
        "apiKey": "",
        "secret": "",
    },
    # {
        # "name": "ACC2",
        # "apiKey": "",
        # "secret": "",
    # },
]

#Диапазон для рыночных ордеров
TAKER_USD_MIN, TAKER_USD_MAX = 5.1, 6

#Диапазон для поджимов
MAKER_USD_MIN, MAKER_USD_MAX = 5.1, 6

#Интервал для рыночных оредров
TAKER_INTERVAL_MIN, TAKER_INTERVAL_MAX = 4, 7

#Минимальй ордер для охоты в USDT
HUNT_THRESHOLD_USD = 3000

#Диапазон поиска
HUNT_PCT = 0.01 / 100

# ===============================================

last_best_bid = None
last_best_ask = None

tick_size = None
step_size = None
contract_size = None
price_precision = None

ACCOUNT_STATE = {}
ACCOUNT_EXCHANGES = {}
ACCOUNT_BALANCE = {}

ORDER_TIMEOUT = 1

# ================== ВСПОМОГАТЕЛЬНЫЕ ==================
def normalize_precision(step):
    s = f"{step:.16f}".rstrip("0").rstrip(".")
    return len(s.split(".")[1]) if "." in s else 0

def floor_price(price, tick_size):
    return math.floor(price / tick_size) * tick_size

def ceil_price(price, tick_size):
    return math.ceil(price / tick_size) * tick_size
    
def usd_to_qty(usd, price):
    raw = usd / (price * contract_size)
    qty = floor(raw / step_size) * step_size
    return round(qty, normalize_precision(step_size))
# ====================================================


# ================== SIM TAKER ==================
async def taker_task():
    global last_best_bid, last_best_ask

    while True:
        await asyncio.sleep(random.uniform(TAKER_INTERVAL_MIN, TAKER_INTERVAL_MAX))

        price = last_best_ask if SIM_DIRECTION == "LONG" else last_best_bid
        if not price:
            continue

        usd = random.uniform(TAKER_USD_MIN, TAKER_USD_MAX)
        qty = usd_to_qty(usd, price)

        if qty <= 0:
            print(f"[SKIP] qty=0 | usd={usd:.2f} price={price}")
            continue

        side = "BUY" if SIM_DIRECTION == "LONG" else "SELL"

        for acc_cfg in ACCOUNTS:
            name = acc_cfg["name"]
            bal = ACCOUNT_BALANCE.get(name)
            if not bal:
                continue  # баланс ещё не пришёл

            usdt_balance = bal.get("USDT", 0)
            qty_balance = usd_to_qty(usdt_balance, price)

            if qty_balance >= qty:
                ex = ACCOUNT_EXCHANGES[name]

                # Асинхронная отправка рыночного ордера
                async def send_market_order(ex, side, qty):
                    try:
                        await ex.create_order(
                            symbol=SYMBOL,
                            type="market",
                            side=side,
                            amount=qty,
                        )
                    except Exception as e:
                        print(f"[TAKER ORDER ERROR] {name}: {e}")

                asyncio.create_task(send_market_order(ex, side, qty))

                print(
                    f"[SIM TAKER {SIM_DIRECTION}] {side} {qty} @ {price:.{price_precision}f} "
                    f"(USD {qty * price * contract_size:.2f}) → [{name}]"
                )
                
                # ✅ ордер выставлен, больше по аккаунтам не идём
                break
                
# ====================================================
last_order_time = {} 
last_maker_order_time = 0

# Асинхронная отправка лимитного ордера
async def send_order(ex, side, qty, price, name):
    try:
        await ex.create_order(
            symbol=SYMBOL,
            type='limit',
            side=side,
            amount=qty,
            price=price,
        )

    except Exception as e:
        print(f"[ORDER ERROR] {name}: {e}")
                                
# ================== SIM MAKER + HUNT ==================
async def maker_task():
    global last_best_bid, last_best_ask
    global tick_size, step_size, contract_size, price_precision
    global last_maker_order_time 

    exchange = ccxt.binance({"options": {"defaultType": "future"}})
    await exchange.load_markets()

    market = exchange.market(SYMBOL)

    tick_size = float(
        next(f["tickSize"] for f in market["info"]["filters"] if f["filterType"] == "PRICE_FILTER")
    )
    step_size = float(
        next(f["stepSize"] for f in market["info"]["filters"] if f["filterType"] == "LOT_SIZE")
    )
    contract_size = float(market.get("contractSize", 1))

    price_precision = normalize_precision(tick_size)

    print(f"SIM {SYMBOL} | DIR={SIM_DIRECTION}")
    print(f"tick={tick_size} step={step_size} contract={contract_size}")
    print("=" * 80)

    while True:
        ob = await exchange.watch_order_book(SYMBOL, 50)
        bids, asks = ob["bids"], ob["asks"]
        if not bids or not asks:
            continue

        best_bid, _ = bids[0]
        best_ask, _ = asks[0]

        last_best_bid = best_bid
        last_best_ask = best_ask

        # ================== MAKER ==================

        if SIM_DIRECTION == "LONG":
            price = round(best_ask - tick_size, price_precision)
            side = "BUY"
            book_side = bids
        else:
            price = round(best_bid + tick_size, price_precision)
            side = "SELL"
            book_side = asks
        
        now = asyncio.get_event_loop().time()
        if now - last_maker_order_time < ORDER_TIMEOUT:
            continue  # ждём таймаут, не выставляем лимитку
            
        if not any(abs(p - price) < tick_size / 2 for p, _ in book_side[:3]):
            usd = random.uniform(MAKER_USD_MIN, MAKER_USD_MAX)
            qty = usd_to_qty(usd, price)
            if qty > 0:
                for acc_cfg in ACCOUNTS:
                    name = acc_cfg["name"]
                    bal = ACCOUNT_BALANCE.get(name)
                    if not bal:
                        continue  # баланс ещё не пришёл, идём к следующему аккаунту
        
                    usdt_balance = bal.get('USDT', 0)
                    print(usdt_balance)
                    qty_balance = usd_to_qty(usdt_balance, price)
        
                    if qty_balance >= qty:
                        ex = ACCOUNT_EXCHANGES[name]  

                        
                        last_maker_order_time = now
                        asyncio.create_task(send_order(ex, side, qty, price, name))
                        
        
                        # ✅ ордер выставлен, больше по аккаунтам не идём
                        break
        
                print(
                    f"[SIM MAKER {SIM_DIRECTION}] {side} {qty} @ {price:.{price_precision}f} "
                    f"(USD {qty * price * contract_size:.2f})"
                )

        # ================== HUNT ==================
        if SIM_DIRECTION == "LONG":
            hunt_min = round(floor_price(best_bid * (1 - HUNT_PCT), tick_size), price_precision)
            hunt_max = best_bid
            
            for bid_price, bid_qty in bids[:30]:
                bid_usd = bid_price * bid_qty * contract_size
                if not (hunt_min <= bid_price <= hunt_max):
                    continue
                if bid_usd < HUNT_THRESHOLD_USD:
                    continue
        
                # ✅ ОБХОД АККАУНТОВ СТРОГО ПО ACCOUNTS
                for acc_cfg in ACCOUNTS:
                    name = acc_cfg["name"]
                    acc = ACCOUNT_STATE.get(name)
                    if not acc:
                        continue
                    if acc["side"] != "long":
                        continue
                    if bid_price <= acc["entry"]:
                        continue
        
                    sell_usd = max(0, bid_usd)
                    sell_qty = usd_to_qty(sell_usd, bid_price)
                    sell_qty = min(sell_qty, acc["size"])
        
                    if sell_qty <= 0:
                        continue
        
                    real_usd = sell_qty * bid_price * contract_size
                    ex = ACCOUNT_EXCHANGES[name]
        
                    # 🔹 асинхронная отправка ордера в фоне
                    async def send_reduce_order(ex, sell_qty):
                        try:
                            await ex.create_order(
                                symbol=SYMBOL,
                                type="limit",
                                side="sell",
                                amount=sell_qty,
                                price=bid_price, 
                                params={"reduceOnly": True, "timeInForce": "IOC"}
                            )
                        except ccxt.InvalidOrder as e:
                            if "ReduceOnly" not in str(e):
                                print(f"[HUNT ERROR] {e}")
        
                    asyncio.create_task(send_reduce_order(ex, sell_qty))
        
                    print(
                        f"[SIM HUNT LONG] SELL {sell_qty} @ {bid_price:.{price_precision}f} "
                        f"(USD {real_usd:.2f}) → HIT {bid_usd:.0f}$ bid"
                    )
                    print(
                        f"    ↳ [{name}] LONG {acc['size']} @ {acc['entry']:.8f}"
                    )
                    break  # ❗ один hunt на OB
                break
        elif SIM_DIRECTION == "SHORT":
            hunt_max = ceil_price(best_ask * (1 + HUNT_PCT), tick_size)
            hunt_min = best_ask

            for ask_price, ask_qty in asks[:30]:
                ask_usd = ask_price * ask_qty * contract_size
                if not (hunt_min <= ask_price <= hunt_max):
                    continue
                if ask_usd < HUNT_THRESHOLD_USD:
                    continue
        
                for acc_cfg in ACCOUNTS:
                    name = acc_cfg["name"]
                    acc = ACCOUNT_STATE.get(name)
                    if not acc:
                        continue
                    if acc["side"] != "short":
                        continue
                    if ask_price >= acc["entry"]:
                        continue
        
                    buy_usd = max(0, ask_usd)
                    buy_qty = usd_to_qty(buy_usd, ask_price)
                    buy_qty = min(buy_qty, acc["size"])
        
                    if buy_qty <= 0:
                        continue
        
                    real_usd = buy_qty * ask_price * contract_size
                    ex = ACCOUNT_EXCHANGES[name]
        
                    async def send_reduce_order(ex, buy_qty):
                        try:
                            await ex.create_order(
                                symbol=SYMBOL,
                                type="limit",
                                side="buy",
                                amount=buy_qty,
                                price=ask_price,
                                params={"reduceOnly": True, "timeInForce": "IOC"}
                            )
                        except ccxt.InvalidOrder as e:
                            if "ReduceOnly" not in str(e):
                                print(f"[HUNT ERROR] {e}")
        
                    asyncio.create_task(send_reduce_order(ex, buy_qty))
        
                    print(
                        f"[SIM HUNT SHORT] BUY {buy_qty} @ {ask_price:.{price_precision}f} "
                        f"(USD {real_usd:.2f}) → HIT {ask_usd:.0f}$ ask"
                    )
                    print(
                        f"    ↳ [{name}] SHORT {acc['size']} @ {acc['entry']:.8f}"
                    )
                    break
                break
# ====================================================



# ================== ACCOUNT WS ==================
async def account_ws_task(acc):
    name = acc["name"]

    ex = ccxt.binance({
        "apiKey": acc["apiKey"],
        "secret": acc["secret"],
        "options": {"defaultType": "future"},
    })
    
    ACCOUNT_EXCHANGES[name] = ex
    
    await ex.load_markets()

    position = {}
    
    async def watch_positions():
        nonlocal position
        while True:
            try:
                for p in await ex.watch_positions():
                    if p["symbol"] == SYMBOL:
                        position = p
            except:
                await asyncio.sleep(1)
                

    async def sync_state():
        while True:
            size = float(position.get("contracts", 0) or 0)
            entry = float(position.get("entryPrice", 0) or 0)
            side = position.get("side", "FLAT")

            ACCOUNT_STATE[name] = {
                "side": side,
                "size": size,
                "entry": entry,
            }
            await asyncio.sleep(0.5)
            
    async def update_balance():
        while True:
            try:
                balance = await ex.fetch_balance()  # REST запрос
                usdt_balance = balance.get('USDT', {}).get('free', 0)
                ACCOUNT_BALANCE[name] = {"USDT": usdt_balance}
            except Exception as e:
                print(f"[BALANCE ERROR] {name}: {e}")
            await asyncio.sleep(1)  # каждая секунда

    await asyncio.gather(watch_positions(), sync_state(), update_balance())
# ====================================================


# ================== MAIN ==================
async def main():
    tasks = [maker_task(), taker_task()]
    for acc in ACCOUNTS:
        tasks.append(account_ws_task(acc))
    await asyncio.gather(*tasks)

asyncio.run(main())
# =========================================
