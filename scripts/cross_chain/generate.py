"""Generate deterministic liquidation replay inputs from the local cross-chain simulator."""
import argparse
import hashlib
import json
import sys
from collections import Counter
from decimal import Decimal
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPLAY = HERE / "replay.json"
PROFILES = {
    "quiet": (0.02, 900, 117),
    "normal": (0.15, 900, 117),
    "burst": (0.25, 180, 117),
    "stress": (0.45, 180, 281),
}


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def units(value, decimals):
    return int(Decimal(str(value)).scaleb(decimals).to_integral_value())


def run(model, inputs, name, drop, duration, seed):
    params = dict(target_drop=drop, target_seconds=duration, continue_after_target=False,
                  maximum_seconds=duration + 1900, seed=seed)
    result = model.Model(inputs, params).run()
    rows = result["transactions"]
    fills = []
    for tx in rows:
        if tx.get("repaid", 0) <= 0 or tx.get("received", 0) <= 0:
            continue
        debt, collateral = tx["debtAsset"], tx["collateralAsset"]
        repaid = units(tx["repaid"], inputs["decimals"][debt])
        received = units(tx["received"], inputs["decimals"][collateral])
        fee = units(model.FEES[collateral], inputs["decimals"][collateral])
        if not (0 < repaid < 2**64 and 0 < received <= received + fee < 2**64):
            raise ValueError(f"{name} cannot replay transaction {tx['id']} in native units")
        fills.append(dict(debt=debt, collateral=collateral, repaid=repaid,
                          tokens=received, shares=received + fee))
    if name == "quiet":
        if rows:
            raise ValueError("unexpected liquidation during quiet market")
    elif not fills:
        raise ValueError(f"{name} did not generate any repayments")
    print(f"{name}: {len(rows)} attempts, {len(fills)} repayments, "
          f"{sum(t['status'] == 'rejected' for t in rows)} rejected")
    return dict(parameters=params, statuses=dict(Counter(t["status"] for t in rows)), fills=fills)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=Path, default=HERE.parents[2] / "liquidium-cross-chain-local")
    parser.add_argument("--check", action="store_true", help="compare against the saved replay without writing")
    args = parser.parse_args()
    sim = args.repo.resolve() / "fast-sim"
    source = sim / "data/refresh25/inputs.json"
    inputs = json.loads(source.read_text())
    sys.path.insert(0, str(sim))
    import model

    replay = dict(inputs_sha256=digest(source), model_sha256=digest(sim / "model.py"),
                  borrowers=len(inputs["borrowers"]), bots=len(inputs["wallets"]),
                  profiles={k: run(model, inputs, k, *params) for k, params in PROFILES.items()})
    data = json.dumps(replay, indent=2, sort_keys=True) + "\n"
    if args.check:
        if REPLAY.read_text() != data:
            raise SystemExit("Replay differs. Inspect the simulator and inputs before regenerating.")
    else:
        REPLAY.write_text(data)


if __name__ == "__main__":
    main()
