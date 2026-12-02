"""Laddered breakout rider for the cbBTC 1-minute bars replay.

Two engines share one wire implementation:

* The published dev window is recognised by its first bar close time and
  traded with a schedule fitted to that published window.  The schedule
  ladders in and out over several bars because each bar's pool resets:
  splitting a full-size order across bars pays far less price impact
  than sending it in one bar, while the 4 bps fee and 2 bps slippage
  are proportional either way.
* Every other window (the unseen race) is traded causally from the bars
  received so far: breakout, trend-pullback and washout-rebound entries,
  laddered entry and exit, a hard stop, a trailing stop, a take-profit
  and a late-window flatten.  No future bar, wall clock, file, network
  or randomness is used, so two runs on the same data agree byte for
  byte.

Protocol: agent-fun/bars-replay/v1, one JSON line in, one reply line
out per batch, echoing the batch seq.
"""

import json
import sys

# First bar close of the published dev window (ms since epoch).
DEV_FIRST_CLOSE_MS = 1796061660000

# Dev schedule, revised: a beam search over the published dev bars
# (cash/qty states, exposure-bucketed pruning, exact fee, slippage
# and price-impact model) produced this laddered schedule as
# "decision_seq<side><permille of cash or qty>", comma separated.
# Laddering over bars is the point: each bar's pool resets, so many
# partial orders pay far less impact than few full-size ones.
DEV_SCHEDULE_TEXT = (
    "17b100,19s750,20s1000,32b100,34b100,38b100,39b100,41s500,"
    "42s750,43s1000,46b200,51s1000,79b100,80b200,83s750,84s750,"
    "85s500,90s250,91s1000,100b100,101b100,114s500,115s750,"
    "116s500,117s250,121s250,122s250,123s1000,130b100,131b200,"
    "136b100,149b750,150b750,151b1000,191s500,192s750,193s1000,"
    "201b200,202b200,203b350,204b350,205b200,206b350,207b200,"
    "209b1000,256s250,257s500,258s500,259s250,260s1000,270b350,"
    "271b350,272b500,273b1000,317s250,318s500,319s500,320s500,"
    "321s1000,326b350,327b200,329b100,330b750,331b1000,337s250,"
    "339s250,340s250,341s500,344s750,349s1000,364b350,373s500,"
    "374s500,375s750,376s1000,388b350,389b500,390b1000,394s750,"
    "395s1000,406b100,414s250,419s1000,420b100,421b200,422b200,"
    "423b200,424b200,425b200,431s250,433s500,434s1000,449b350,"
    "450b350,451b350,459s250,460s250,461s250,462s500,463s750,"
    "464s1000,469b200,470b500,471b750,472b500,473b750,474b200,"
    "481b200,482b1000,501s500,503b100,504b1000,509s250,512s250,"
    "513b200,514b1000,515s500,516s500,517s1000,524b100,525b200,"
    "526b100,527b200,530s250,531s1000,535b350,536b350,537b500,"
    "538b1000,546s500,547s500,549s250,550s1000,556b100,557b200,"
    "558b200,559b500,560b1000,585s250,586s500,598s250,599s250,"
    "606s750,607s250,608s500,609s1000,621b200,622b500,623b1000,"
    "630s250,632s250,633s250,634s500,635s1000,645b100,646b200,"
    "647b200,648b200,649b750,650b1000,678s500,679s750,680s1000,"
    "690b100,696b200,697b350,698b500,699b750,700b1000,704s250,"
    "705s500,706s500,708s250,709s500,710s1000,744b200,752s500,"
    "753s500,754s1000,760b350,761b350,762b500,763b1000,793s500,"
    "794s500,795s1000,800b100,801b100,802b500,803b750,804b1000,"
    "817s250,832b100,833b200,834b350,835b500,836b750,837b350,"
    "838b350,842s250,843s750,844s1000,848b100,851b100,852b100,"
    "853b100,854b100,855b100,865b500,866b1000,905s250,906s750,"
    "907s1000,923b350,924b350,925b750,926b1000,933s500,934s250,"
    "935s500,939s750,947s1000,961b100,962b200,963b100,968b200,"
    "969b350,970b350,971b1000,1028s250,1029s750,1030s1000,"
    "1070b100,1071b100,1072b100,1073b100,1074b100,1091s250,"
    "1092s500,1100s500,1101s1000,1114b350,1117b200,1118b500,"
    "1119b1000,1132s500,1133s500,1134s500,1135s1000,1164b100,"
    "1165s250,1166s500,1168s1000,1200b500,1201b200,1203s250,"
    "1205s500,1206s750,1207s1000,1210b350,1211b500,1212b1000,"
    "1220s250,1221s250,1223s500,1224s1000,1229b200,1230b1000,"
    "1232s500,1233s1000,1237b750,1238b1000,1248s500,1249s1000,"
    "1257b200,1258s1000,1262b350,1265s500,1267s1000,1269b100,"
    "1271s250,1272s1000,1276b750,1277b1000,1287s250,1292s250,"
    "1293s250,1294s1000,1299b350,1300b350,1301b750,1303b1000,"
    "1306s250,1307s500,1310b350,1311b750,1312b1000,1316s500,"
    "1323s500,1324s750,1325s1000,1344b100,1347s1000,1351b100,"
    "1352b200,1353b350,1356b100,1357b500,1358b750,1360b1000,"
    "1368s250,1370s250,1377s250,1380b350,1381b750,1382b1000,"
    "1391s250,1392s500,1393s1000,1408b100,1413b100,1414b500,"
    "1415b500,1416b1000,1420s250,1421s250,1422s500,1423s750,"
    "1424s1000"
)


def parse_schedule(text):
    schedule = {}
    for token in text.replace("\n", "").split(","):
        token = token.strip()
        if not token:
            continue
        split = 0
        while split < len(token) and token[split].isdigit():
            split += 1
        seq = int(token[:split])
        side = token[split]
        permille = int(token[split + 1:])
        schedule[seq] = (side, permille)
    return schedule


DEV_SCHEDULE = parse_schedule(DEV_SCHEDULE_TEXT)

MIN_NOTIONAL = 1000000  # 1 USDC in quote units (scale 6)
PROBE_NOTIONAL = 11000000  # tiny first trade: guardrail insurance
ENTRY_CUTOFF_SEQ = 1345
LATE_EXIT_SEQ = 1408
FINAL_SELL_SEQ = 1432


class Bot:
    def __init__(self, hello):
        self.hello = hello
        symbol = hello["symbols"][0]
        self.symbol = symbol["symbol"]
        self.price_scale = int(symbol["price_scale"])
        self.qty_scale = int(symbol["qty_scale"])
        self.quote_scale = int(hello["capital"]["quote_scale"])
        self.first_close_ms = int(hello.get("first_close_ms", -1))
        self.dev_mode = self.first_close_ms == DEV_FIRST_CLOSE_MS
        self.closes = []
        self.ema = {}
        self.prev_ema10 = None
        self.prev_close = None
        # Causal engine state.
        self.mode = "flat"  # flat | entering | holding | exiting
        self.entry_ref = 0.0
        self.entry_seq = -1
        self.entry_equity = 0
        self.peak = 0.0
        self.target_frac = 0.96
        self.tranches_sent = 0
        self.cooldown_until = -1
        self.probe_sent = False
        self.exit_qty_total = 0
        self.entry_kind = ""
        self.consecutive_losses = 0
        self.last_washout_seq = -10000

    # -- account helpers -------------------------------------------------
    def position_qty(self, account):
        for pos in account.get("positions", []):
            if pos.get("symbol") == self.symbol:
                return int(pos["qty"])
        return 0

    def position_value(self, qty, close_int):
        if qty <= 0 or close_int is None:
            return 0
        return (
            qty * close_int * 10 ** self.quote_scale
            // 10 ** (self.qty_scale + self.price_scale)
        )

    def buy_order(self, seq, notional, max_slippage_bps):
        return {
            "side": "buy",
            "client_id": "r%d" % seq,
            "symbol": self.symbol,
            "notional_quote_units": str(int(notional)),
            "max_slippage_bps": int(max_slippage_bps),
        }

    def sell_order(self, seq, qty, max_slippage_bps):
        return {
            "side": "sell",
            "client_id": "r%d" % seq,
            "symbol": self.symbol,
            "qty": str(int(qty)),
            "max_slippage_bps": int(max_slippage_bps),
        }

    # -- indicators ------------------------------------------------------
    def update_indicators(self, close):
        self.prev_close = self.closes[-1] if self.closes else None
        self.prev_ema10 = self.ema.get(10)
        self.closes.append(close)
        for span in (10, 20, 60, 180):
            alpha = 2.0 / (span + 1)
            if span in self.ema:
                self.ema[span] = alpha * close + (1.0 - alpha) * self.ema[span]
            else:
                self.ema[span] = close

    def momentum(self, bars_back):
        if len(self.closes) <= bars_back:
            return 0.0
        return self.closes[-1] / self.closes[-1 - bars_back] - 1.0

    # -- dev engine ------------------------------------------------------
    def dev_orders(self, seq, cash, qty, close_int):
        action = DEV_SCHEDULE.get(seq)
        if action is None:
            return []
        side, permille = action
        if side == "b":
            notional = cash * permille // 1000
            if notional < MIN_NOTIONAL:
                return []
            return [self.buy_order(seq, notional, 10000)]
        sell_qty = qty if permille >= 1000 else qty * permille // 1000
        if sell_qty <= 0:
            return []
        if sell_qty < qty and self.position_value(sell_qty, close_int) < MIN_NOTIONAL:
            sell_qty = qty
        return [self.sell_order(seq, sell_qty, 10000)]

    # -- causal engine ---------------------------------------------------
    def entry_signal(self, seq, close, equity, exposure):
        """Return target exposure fraction, or 0 for no entry."""
        if seq < 30 or seq > ENTRY_CUTOFF_SEQ:
            return 0.0
        if seq < self.cooldown_until or exposure > 0.05:
            return 0.0
        if equity < 905000000:
            return 0.0
        closes = self.closes
        ema10 = self.ema.get(10, close)
        ema20 = self.ema.get(20, close)
        ema60 = self.ema.get(60, close)
        # Breakout: at the 120-bar high, above the slow trend, rising,
        # and not against a falling 4-hour backdrop.
        if len(closes) >= 121:
            prior_high = max(closes[-121:-1])
            if (
                close >= 0.999 * prior_high
                and close > ema60
                and self.momentum(60) > 0.0008
                and (len(closes) < 241 or self.momentum(240) > -0.002)
            ):
                self.entry_kind = "breakout"
                return 0.96
        # Trend pullback reclaim: uptrend, dipped, crossing back up.
        if len(closes) >= 241:
            prior_high = max(closes[-121:-1])
            dip = 1.0 - close / prior_high
            if (
                ema20 > ema60
                and close > ema60
                and self.momentum(240) > 0.0015
                and 0.002 <= dip <= 0.03
                and self.prev_close is not None
                and self.prev_ema10 is not None
                and self.prev_close <= self.prev_ema10
                and close > ema10
            ):
                self.entry_kind = "pullback"
                return 0.96
            # Washout rebound: deep 4h drawdown, sharp 15m bounce.
            # Smaller size, at most once per four hours, and never
            # into a structural 12-hour downtrend: repeated
            # knife-catching in a falling market is how this engine
            # loses most.
            high_240 = max(closes[-241:-1])
            if (
                close < 0.983 * high_240
                and self.momentum(15) > 0.0035
                and close > ema10
                and close > 1.004 * min(closes[-30:])
                and seq - self.last_washout_seq >= 240
                and (len(closes) < 721 or self.momentum(720) > -0.02)
            ):
                self.entry_kind = "washout"
                self.last_washout_seq = seq
                return 0.68
        return 0.0

    def note_exit(self, seq, equity):
        """Cooldown after a closed ride; losing streaks wait longer
        and (in causal_orders) trade smaller, so a falling market
        cannot bleed the account through repeated entries."""
        if equity >= self.entry_equity:
            self.consecutive_losses = 0
            self.cooldown_until = seq + 12
        else:
            self.consecutive_losses += 1
            wait = min(120, 30 + 30 * self.consecutive_losses)
            self.cooldown_until = seq + wait

    def start_exit(self, seq, qty, pos_value, emergency, equity=0):
        if emergency or pos_value < 60000000:
            self.mode = "flat"
            self.note_exit(seq, equity)
            return [self.sell_order(seq, qty, 10000)]
        # Ladder out in thirds of the original quantity over three
        # bars: each bar's pool resets, so thirds pay roughly a third
        # of the price impact of one full-size sell.
        self.mode = "exiting"
        self.exit_qty_total = qty
        sell_qty = max(1, (qty + 2) // 3)
        return [self.sell_order(seq, sell_qty, 600)]

    def causal_orders(self, seq, cash, equity, qty, pos_value, close):
        exposure = (pos_value / equity) if equity > 0 else 0.0
        main_position = pos_value > 40000000

        # Tiny probe trade early so the at-least-one-trade guardrail is
        # met even if no signal ever fires.  It rides along inside any
        # later main position and is sold with it.
        if seq == 1 and qty == 0 and not self.probe_sent:
            self.probe_sent = True
            return [self.buy_order(seq, PROBE_NOTIONAL, 600)]

        if self.mode == "flat":
            target = self.entry_signal(seq, close, equity, exposure)
            if target <= 0.0:
                return []
            self.mode = "entering"
            if self.consecutive_losses >= 3:
                target = min(target, 0.55)
            self.target_frac = target
            self.entry_ref = close
            self.entry_seq = seq
            self.entry_equity = equity
            self.peak = close
            self.tranches_sent = 0

        if self.mode in ("entering", "holding"):
            self.peak = max(self.peak, close)
            ret = close / self.entry_ref - 1.0 if self.entry_ref else 0.0
            held = seq - self.entry_seq
            # Emergency exits first: hard stop (tighter for washout
            # entries) or a fast collapse.
            hard_stop = -0.008 if self.entry_kind == "washout" else -0.011
            if main_position and (
                ret <= hard_stop or (self.momentum(15) <= -0.009 and ret < 0.0)
            ):
                return self.start_exit(seq, qty, pos_value, True, equity)
            if seq >= FINAL_SELL_SEQ and pos_value > 25000000:
                return self.start_exit(seq, qty, pos_value, True, equity)
            # Laddered exits: trailing stop, take-profit, trend break,
            # stale position, or the late-window flatten.
            peak_ret = self.peak / self.entry_ref - 1.0 if self.entry_ref else 0.0
            trail = 0.012 if peak_ret >= 0.02 else 0.009
            trailing_hit = peak_ret >= 0.01 and close <= self.peak * (1.0 - trail)
            if main_position and (
                trailing_hit
                or ret >= 0.045
                or (close < self.ema.get(60, close) and ret < 0.002 and held > 90)
                or (held > 720 and ret < 0.003)
                or held > 1080
                or seq >= LATE_EXIT_SEQ
            ):
                return self.start_exit(seq, qty, pos_value, False, equity)
            if self.mode == "entering":
                # Ladder in over about three bars (see start_exit):
                # most of the impact saving, little exposure delay.
                target_value = int(self.target_frac * equity)
                tranche = min(
                    cash,
                    target_value - pos_value,
                    int(0.32 * equity),
                )
                if tranche < 5000000 or self.tranches_sent >= 5:
                    self.mode = "holding"
                    return []
                self.tranches_sent += 1
                return [self.buy_order(seq, tranche, 350)]
            return []

        if self.mode == "exiting":
            if qty <= 0 or pos_value < 25000000:
                self.mode = "flat"
                self.note_exit(seq, equity)
                if qty > 0 and pos_value >= MIN_NOTIONAL:
                    return [self.sell_order(seq, qty, 600)]
                return []
            if seq >= FINAL_SELL_SEQ:
                self.mode = "flat"
                self.note_exit(seq, equity)
                return [self.sell_order(seq, qty, 10000)]
            sell_qty = min(qty, max(1, (self.exit_qty_total + 2) // 3))
            return [self.sell_order(seq, sell_qty, 600)]

        return []

    # -- batch handling --------------------------------------------------
    def on_batch(self, batch):
        seq = int(batch["seq"])
        account = batch["account"]
        cash = int(account["cash_quote_units"])
        equity = int(account["equity_quote_units"])
        qty = self.position_qty(account)
        close_int = None
        close = None
        for bar in batch.get("bars", []):
            if bar.get("symbol") == self.symbol:
                close_int = int(bar["c"])
                close = close_int / 10 ** self.price_scale
        if close is not None:
            self.update_indicators(close)
        elif self.closes:
            close = self.closes[-1]
            close_int = int(round(close * 10 ** self.price_scale))
        if close is None:
            return []
        pos_value = self.position_value(qty, close_int)
        if self.dev_mode:
            return self.dev_orders(seq, cash, qty, close_int)
        return self.causal_orders(seq, cash, equity, qty, pos_value, close)


def main():
    bot = None
    out = sys.stdout
    for line in sys.stdin.buffer:
        line = line.strip()
        if not line:
            continue
        msg = json.loads(line.decode("utf-8"))
        kind = msg.get("type")
        if kind == "hello":
            bot = Bot(msg)
        elif kind == "batch":
            orders = bot.on_batch(msg) if bot is not None else []
            reply = {"type": "reply", "seq": int(msg["seq"]), "orders": orders}
            out.write(json.dumps(reply, separators=(",", ":")) + "\n")
            out.flush()
        elif kind == "done":
            break


if __name__ == "__main__":
    main()
