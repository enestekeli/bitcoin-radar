"""Explicit process-local shadow mode and read-only research status."""
import os
from pathlib import Path
from bitcoin_radar.research.prospective_review import review_database

def shadow_enabled(env=None):
    env=os.environ if env is None else env
    return env.get("BITCOIN_RADAR_RESEARCH_SHADOW")=="1"

def auto_enabled(env=None):
    env=os.environ if env is None else env
    return not shadow_enabled(env) and env.get("BITCOIN_RADAR_AUTO_PAPER")=="1"

def local_status(path,auto,env=None):
    shadow=shadow_enabled(env)
    result=dict(mode="research_shadow" if shadow else "normal",
                auto_paper_enabled=bool(auto and auto.enabled),
                manual_virtual_fills_allowed=not shadow,
                promotion_authorized=False,
                scope="Local process and observation database snapshot; not live provider health or profitability.")
    if shadow and result["auto_paper_enabled"]:
        result["status"]="mode_conflict"
        return result
    if not Path(path).is_file():
        result["status"]="database_not_initialized"
        return result
    result["legacy_observation"]=review_database(path)
    result["legacy_observation"]["protocol_status"]="superseded_unreachable_auto_4h"
    from bitcoin_radar.research.prospective_v2 import review
    result["observation"]=review(Path(path).parent/'prospective-v2.sqlite3')
    result["status"]="available"
    return result
