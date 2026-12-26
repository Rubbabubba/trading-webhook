"""Run the established Demo maker and the isolated sports shadow collector."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import threading
import time

from .kalshi_demo_v5_maker_worker import run as run_maker
from .kalshi_external_sleeves_worker import run as run_research_sleeves
from .kalshi_wallet_copy_worker import supervise as wallet_copy_supervisor
from .sports_persistent_passive_worker import run as run_sports


def sports_supervisor(root):
    while True:
        try:
            run_sports(root/'sports-challenger')
        except Exception as exc:
            # The shadow collector has no order path and must never take down
            # reconciliation or the established all-market Demo worker.
            print(json.dumps({
                'at': datetime.now(timezone.utc).isoformat(),
                'event': 'sports_challenger_supervisor_restart',
                'error_type': type(exc).__name__,
            }), flush=True)
            time.sleep(60)


def research_sleeves_supervisor(root):
    while True:
        try:
            run_research_sleeves(root)
        except Exception as exc:
            print(json.dumps({
                'at': datetime.now(timezone.utc).isoformat(),
                'event': 'research_sleeves_supervisor_restart',
                'error_type': type(exc).__name__,
            }), flush=True)
            time.sleep(60)


def wallet_research_supervisor(root):
    from .kalshi_wallet_profitability import run
    from .kalshi_research_storage import compact_research,maintain,save
    try:
        compact_research(root)
    except Exception as exc:
        save(root/'hermes-compaction.json',dict(at=time.time(),error=type(exc).__name__))
    threading.Thread(target=maintain,args=(root,),daemon=True).start()
    while True:
        try:run(root)
        except Exception as e:
            print(json.dumps(dict(event="wallet_research_restart",error_type=type(e).__name__)),flush=True)
            time.sleep(30)


def matched_wallet_supervisor(root):
    from .kalshi_wallet_matched_demo import run
    while True:
        try:
            run(root)
        except Exception as error:
            print(json.dumps(dict(event='wallet_matched_demo_restart',
                                  error_type=type(error).__name__)), flush=True)
            time.sleep(30)


def cap_shadow_supervisor(root):
    from .kalshi_wallet_cap_shadow import run
    while True:
        try:
            run(root)
        except Exception as error:
            print(json.dumps(dict(event='wallet_cap_shadow_restart',
                                  error_type=type(error).__name__)), flush=True)
            time.sleep(30)


def run(data_root, cycles=None):
    root = Path(data_root).resolve()
    root.mkdir(parents=True, exist_ok=True)
    if cycles is None:
        from .kalshi_research_storage import offload
        from .kalshi_research_windows import sweep
        from .kalshi_research_score import supervise
        for research_task in (sweep,supervise,offload):
            threading.Thread(target=research_task,args=(root,),daemon=True).start()
        threading.Thread(target=sports_supervisor, args=(root,), daemon=True).start()
        threading.Thread(target=research_sleeves_supervisor, args=(root,), daemon=True).start()
        threading.Thread(target=wallet_copy_supervisor, args=(root,), daemon=True).start()
        threading.Thread(target=wallet_research_supervisor, args=(root,), daemon=True).start()
        from .kalshi_wallet_targeted_control import supervise as targeted_controls
        threading.Thread(target=targeted_controls, args=(root,), daemon=True).start()
        from .kalshi_wallet_feed_shadow import run as wallet_feed_shadow
        threading.Thread(target=wallet_feed_shadow, args=(root,), daemon=True).start()
        threading.Thread(target=matched_wallet_supervisor, args=(root,), daemon=True).start()
        threading.Thread(target=cap_shadow_supervisor, args=(root,), daemon=True).start()
    else:
        # Bounded validation runs exercise both services without a background
        # thread surviving the test process.
        run_sports(root/'sports-challenger', cycles=cycles)
        run_research_sleeves(root, cycles=cycles)
    run_maker(root, cycles=cycles, wallet_copy_inventory=cycles is None)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--data-root', default='/var/data/kalshi-demo-v9')
    parser.add_argument('--cycles', type=int)
    args = parser.parse_args(argv)
    run(args.data_root, cycles=args.cycles)


if __name__ == '__main__':
    main()
